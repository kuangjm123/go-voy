package aigw

import (
	"math"
	"sync"
	"time"
)

// SupplyConfig tunes supply-side AIMD adaptive concurrency, priority load
// shedding, P0 capacity capping, and saturated-period single-team fairness.
type SupplyConfig struct {
	DefaultInitialConcurrency int     // initial AIMD window when target omits MaxConcurrency (default 64)
	DefaultMinConcurrency     int     // AIMD floor (default 2)
	DefaultMaxConcurrency     int     // AIMD ceiling when target omits MaxConcurrency (default 256)
	AIMDAdditiveStep          float64 // increase per healthy response (default 1.0)
	AIMDMultiplicativeFactor  float64 // decrease factor on 429/5xx/high latency (default 0.7)
	HighLatencyThreshold      time.Duration
	P2ShedUtilization         float64 // shed P2_BATCH at >= this pool utilization (default 0.70)
	P1ShedUtilization         float64 // shed P1_NORMAL at >= this pool utilization (default 0.90)
	SaturationThreshold       float64 // enable single-team share cap at >= this utilization (default 0.80)
	MaxTeamShareOnSaturation  float64 // max fraction of pool/target capacity one team may hold when saturated (default 0.50)
	MaxP0CapacityShare        float64 // max fraction of pool/target capacity P0 may hold when saturated (default 0.40)
	ActiveNodes               int     // used to scale static RPM/TPM fallback locally: ceil(limit / active_nodes)
}

func (c *SupplyConfig) withDefaults() SupplyConfig {
	out := *c
	if out.DefaultInitialConcurrency <= 0 {
		out.DefaultInitialConcurrency = 64
	}
	if out.DefaultMinConcurrency <= 0 {
		out.DefaultMinConcurrency = 2
	}
	if out.DefaultMaxConcurrency <= 0 {
		out.DefaultMaxConcurrency = 256
	}
	if out.DefaultInitialConcurrency > out.DefaultMaxConcurrency {
		out.DefaultInitialConcurrency = out.DefaultMaxConcurrency
	}
	if out.AIMDAdditiveStep <= 0 {
		out.AIMDAdditiveStep = 1.0
	}
	if out.AIMDMultiplicativeFactor <= 0 || out.AIMDMultiplicativeFactor >= 1 {
		out.AIMDMultiplicativeFactor = 0.7
	}
	if out.P2ShedUtilization <= 0 {
		out.P2ShedUtilization = 0.70
	}
	if out.P1ShedUtilization <= 0 {
		out.P1ShedUtilization = 0.90
	}
	if out.SaturationThreshold <= 0 {
		out.SaturationThreshold = 0.80
	}
	if out.MaxTeamShareOnSaturation <= 0 || out.MaxTeamShareOnSaturation > 1 {
		out.MaxTeamShareOnSaturation = 0.50
	}
	if out.MaxP0CapacityShare <= 0 || out.MaxP0CapacityShare > 1 {
		out.MaxP0CapacityShare = 0.40
	}
	if out.ActiveNodes < 1 {
		out.ActiveNodes = 1
	}
	return out
}

// TargetSupplyLimits configures optional per-target supply-side limits.
type TargetSupplyLimits struct {
	MaxConcurrency int
	MinConcurrency int
	StaticRPM      uint64 // global RPM; scaled locally by ceil(rpm / active_nodes)
	StaticTPM      uint64 // global TPM; scaled locally by ceil(tpm / active_nodes)
	AIMDEnabled    bool
}

type targetKey struct {
	pool   string
	target string
}

type minuteWindowCounter struct {
	bucket int64
	value  int64
}

type targetState struct {
	limits       TargetSupplyLimits
	aimdWindow   float64
	inFlight     int
	p0InFlight   int
	teamInFlight map[string]int
	rpmCounter   minuteWindowCounter
	tpmCounter   minuteWindowCounter
}

// SupplyController implements pure local supply-side per-attempt AIMD adaptive
// concurrency, local static RPM/TPM fallback, pre-Stage-2 priority Load Shedding,
// P0 total capacity capping, and saturated-period single-team share fairness.
type SupplyController struct {
	mu       sync.Mutex
	cfg      SupplyConfig
	targets  map[targetKey]*targetState
	adaptive *AdaptiveTracker
	nowFunc  func() time.Time
}

// NewSupplyController constructs a SupplyController backed by optional AdaptiveTracker.
func NewSupplyController(cfg SupplyConfig, adaptive *AdaptiveTracker) *SupplyController {
	return &SupplyController{
		cfg:      cfg.withDefaults(),
		targets:  make(map[targetKey]*targetState),
		adaptive: adaptive,
		nowFunc:  time.Now,
	}
}

// SetActiveNodes dynamically adjusts the node divisor for static RPM/TPM fallbacks.
func (s *SupplyController) SetActiveNodes(n int) {
	if s == nil {
		return
	}
	if n < 1 {
		n = 1
	}
	s.mu.Lock()
	s.cfg.ActiveNodes = n
	s.mu.Unlock()
}

// ConfigureTarget registers or updates explicit supply limits for a (pool, target).
func (s *SupplyController) ConfigureTarget(pool, target string, lim TargetSupplyLimits) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	k := targetKey{pool: pool, target: target}
	st, ok := s.targets[k]
	if !ok {
		st = s.newTargetStateLocked(lim)
		s.targets[k] = st
		return
	}
	st.limits = s.normalizeTargetLimitsLocked(lim)
	if st.aimdWindow > float64(st.limits.MaxConcurrency) {
		st.aimdWindow = float64(st.limits.MaxConcurrency)
	}
	if st.aimdWindow < float64(st.limits.MinConcurrency) {
		st.aimdWindow = float64(st.limits.MinConcurrency)
	}
}

func (s *SupplyController) normalizeTargetLimitsLocked(lim TargetSupplyLimits) TargetSupplyLimits {
	out := lim
	if out.MaxConcurrency <= 0 {
		out.MaxConcurrency = s.cfg.DefaultMaxConcurrency
	}
	if out.MinConcurrency <= 0 {
		out.MinConcurrency = s.cfg.DefaultMinConcurrency
	}
	if out.MinConcurrency > out.MaxConcurrency {
		out.MinConcurrency = out.MaxConcurrency
	}
	return out
}

func (s *SupplyController) newTargetStateLocked(lim TargetSupplyLimits) *targetState {
	nl := s.normalizeTargetLimitsLocked(lim)
	initWin := float64(nl.MaxConcurrency)
	if lim.MaxConcurrency <= 0 && s.cfg.DefaultInitialConcurrency < nl.MaxConcurrency {
		initWin = float64(s.cfg.DefaultInitialConcurrency)
	}
	if initWin < float64(nl.MinConcurrency) {
		initWin = float64(nl.MinConcurrency)
	}
	return &targetState{
		limits:       nl,
		aimdWindow:   initWin,
		teamInFlight: make(map[string]int),
	}
}

func (s *SupplyController) getOrCreateTargetLocked(cand AttemptCandidate) *targetState {
	k := targetKey{pool: cand.Pool, target: cand.Target}
	st, ok := s.targets[k]
	if !ok {
		st = s.newTargetStateLocked(cand.Supply)
		s.targets[k] = st
	} else if cand.Supply.MaxConcurrency > 0 || cand.Supply.StaticRPM > 0 || cand.Supply.StaticTPM > 0 {
		// Refresh dynamic limits from latest snapshot while preserving live AIMD/in-flight state.
		nl := s.normalizeTargetLimitsLocked(cand.Supply)
		st.limits = nl
		if st.aimdWindow > float64(nl.MaxConcurrency) {
			st.aimdWindow = float64(nl.MaxConcurrency)
		}
		if st.aimdWindow < float64(nl.MinConcurrency) {
			st.aimdWindow = float64(nl.MinConcurrency)
		}
	}
	return st
}

// effectiveLimitLocked returns the current concurrency limit for st.
func (st *targetState) effectiveLimitLocked() int {
	if st.limits.AIMDEnabled {
		v := int(math.Floor(st.aimdWindow))
		if v < st.limits.MinConcurrency {
			return st.limits.MinConcurrency
		}
		if v > st.limits.MaxConcurrency {
			return st.limits.MaxConcurrency
		}
		return v
	}
	return st.limits.MaxConcurrency
}

// ShouldShedPreStage2 inspects local aggregate saturation across the candidate
// targets BEFORE Stage 2 Redis Pipeline runs. Returns (shed, reason, retryAfter).
// Zero Redis dependency: protects Redis from overload storms during saturation!
func (s *SupplyController) ShouldShedPreStage2(plan []AttemptCandidate, teamID string, prio TrafficPriority) (bool, string, time.Duration) {
	if s == nil || len(plan) == 0 {
		return false, "", 0
	}
	effPrio := prio.Effective()

	s.mu.Lock()
	defer s.mu.Unlock()

	var totalCap, totalInFlight, totalP0, totalTeam int
	for _, cand := range plan {
		st := s.getOrCreateTargetLocked(cand)
		totalCap += st.effectiveLimitLocked()
		totalInFlight += st.inFlight
		totalP0 += st.p0InFlight
		if teamID != "" {
			totalTeam += st.teamInFlight[teamID]
		}
	}
	if totalCap <= 0 {
		return false, "", 0
	}
	util := float64(totalInFlight) / float64(totalCap)

	// 1. Priority Load Shedding (P2 shed first, then P1; P0 protected up to P0 capacity cap)
	switch effPrio {
	case PriorityP2Batch:
		if util >= s.cfg.P2ShedUtilization {
			return true, "load_shedding_p2", time.Second
		}
	case PriorityP1Normal:
		if util >= s.cfg.P1ShedUtilization {
			return true, "load_shedding_p1", time.Second
		}
	case PriorityP0Critical:
		if util >= s.cfg.SaturationThreshold {
			p0Cap := int(math.Floor(float64(totalCap) * s.cfg.MaxP0CapacityShare))
			if p0Cap < 1 {
				p0Cap = 1
			}
			if totalP0 >= p0Cap {
				return true, "p0_capacity_cap", time.Second
			}
		}
	}

	// 2. Saturated-period single-team max in-flight share cap (unrestricted when idle!)
	if teamID != "" && util >= s.cfg.SaturationThreshold {
		teamCap := int(math.Floor(float64(totalCap) * s.cfg.MaxTeamShareOnSaturation))
		if teamCap < 1 {
			teamCap = 1
		}
		if totalTeam >= teamCap {
			return true, "saturated_team_share_cap", time.Second
		}
	}
	return false, "", 0
}

// AcquireAttempt attempts to reserve supply-side capacity on a single Target
// for one upstream attempt. When rejected, the router skips this target and
// tries the next candidate in Plan.
func (s *SupplyController) AcquireAttempt(cand AttemptCandidate, teamID string, prio TrafficPriority, estTokens int64) (release func(statusCode int, actualTokens int64, latency time.Duration, err error), ok bool, reason string) {
	if s == nil {
		return func(int, int64, time.Duration, error) {}, true, ""
	}
	effPrio := prio.Effective()
	now := s.nowFunc()
	bucket := now.UTC().Unix() / 60

	s.mu.Lock()
	defer s.mu.Unlock()

	st := s.getOrCreateTargetLocked(cand)
	lim := st.effectiveLimitLocked()

	// 1. Concurrency (AIMD or static MaxConcurrency)
	if st.inFlight >= lim {
		return nil, false, "target_concurrency_limit"
	}

	util := float64(st.inFlight) / float64(max(1, lim))
	// 2. Saturated-period single-team share & P0 cap on target
	if util >= s.cfg.SaturationThreshold {
		if effPrio == PriorityP0Critical {
			p0Cap := int(math.Floor(float64(lim) * s.cfg.MaxP0CapacityShare))
			if p0Cap < 1 {
				p0Cap = 1
			}
			if st.p0InFlight >= p0Cap {
				return nil, false, "target_p0_cap"
			}
		}
		if teamID != "" {
			teamCap := int(math.Floor(float64(lim) * s.cfg.MaxTeamShareOnSaturation))
			if teamCap < 1 {
				teamCap = 1
			}
			if st.teamInFlight[teamID] >= teamCap {
				return nil, false, "target_team_share_cap"
			}
		}
	}

	// 3. Local static RPM fallback (scaled by ceil(rpm / active_nodes))
	if st.limits.StaticRPM > 0 {
		if st.rpmCounter.bucket != bucket {
			st.rpmCounter = minuteWindowCounter{bucket: bucket, value: 0}
		}
		localRPM := scaleSupplyLimit(st.limits.StaticRPM, s.cfg.ActiveNodes)
		if uint64(st.rpmCounter.value+1) > localRPM {
			return nil, false, "target_static_rpm"
		}
	}

	// 4. Local static TPM fallback (scaled by ceil(tpm / active_nodes))
	reservedTPM := int64(0)
	if st.limits.StaticTPM > 0 && estTokens > 0 {
		if st.tpmCounter.bucket != bucket {
			st.tpmCounter = minuteWindowCounter{bucket: bucket, value: 0}
		}
		localTPM := scaleSupplyLimit(st.limits.StaticTPM, s.cfg.ActiveNodes)
		if uint64(st.tpmCounter.value)+uint64(estTokens) > localTPM {
			return nil, false, "target_static_tpm"
		}
		st.tpmCounter.value += estTokens
		reservedTPM = estTokens
	}
	if st.limits.StaticRPM > 0 {
		st.rpmCounter.value++
	}

	// Admit!
	st.inFlight++
	if effPrio == PriorityP0Critical {
		st.p0InFlight++
	}
	if teamID != "" {
		st.teamInFlight[teamID]++
	}

	var once sync.Once
	return func(statusCode int, actualTokens int64, latency time.Duration, err error) {
		once.Do(func() {
			s.releaseAttempt(cand, teamID, effPrio, bucket, reservedTPM, statusCode, actualTokens, latency, err)
		})
	}, true, ""
}

func (s *SupplyController) releaseAttempt(
	cand AttemptCandidate,
	teamID string,
	prio TrafficPriority,
	resBucket int64,
	reservedTPM int64,
	statusCode int,
	actualTokens int64,
	latency time.Duration,
	err error,
) {
	s.mu.Lock()
	defer s.mu.Unlock()

	k := targetKey{pool: cand.Pool, target: cand.Target}
	st, ok := s.targets[k]
	if !ok {
		return
	}
	if st.inFlight > 0 {
		st.inFlight--
	}
	if prio == PriorityP0Critical && st.p0InFlight > 0 {
		st.p0InFlight--
	}
	if teamID != "" {
		if c := st.teamInFlight[teamID] - 1; c <= 0 {
			delete(st.teamInFlight, teamID)
		} else {
			st.teamInFlight[teamID] = c
		}
	}

	// Settle or refund local static TPM in the same minute bucket.
	if reservedTPM > 0 && st.tpmCounter.bucket == resBucket {
		if actualTokens >= 0 && statusCode >= 200 && statusCode < 300 {
			st.tpmCounter.value += actualTokens - reservedTPM
		} else {
			st.tpmCounter.value -= reservedTPM
		}
		if st.tpmCounter.value < 0 {
			st.tpmCounter.value = 0
		}
	}

	// AIMD concurrency adaptation
	if st.limits.AIMDEnabled {
		isCongested := err != nil || statusCode == 429 || statusCode >= 500 ||
			(s.cfg.HighLatencyThreshold > 0 && latency > s.cfg.HighLatencyThreshold)
		if isCongested {
			st.aimdWindow = math.Max(float64(st.limits.MinConcurrency), st.aimdWindow*s.cfg.AIMDMultiplicativeFactor)
		} else if statusCode >= 200 && statusCode < 300 {
			st.aimdWindow = math.Min(float64(st.limits.MaxConcurrency), st.aimdWindow+s.cfg.AIMDAdditiveStep)
		}
	}

	// Also feed AdaptiveTracker EWMA for pool ordering.
	if s.adaptive != nil && latency > 0 {
		isErr := err != nil || statusCode == 0 || statusCode == 429 || statusCode >= 500
		s.adaptive.Record(cand.Pool, cand.Target, cand.UpstreamModel, latency, isErr)
	}
}

// TargetAIMDLimit inspects the current effective concurrency window for a target (for metrics/tests).
func (s *SupplyController) TargetAIMDLimit(pool, target string) int {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.targets[targetKey{pool: pool, target: target}]
	if !ok {
		return 0
	}
	return st.effectiveLimitLocked()
}

// TargetInFlight inspects the current in-flight count for a target (for metrics/tests).
func (s *SupplyController) TargetInFlight(pool, target string) int {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.targets[targetKey{pool: pool, target: target}]
	if !ok {
		return 0
	}
	return st.inFlight
}

func scaleSupplyLimit(limit uint64, activeNodes int) uint64 {
	if activeNodes <= 1 {
		return limit
	}
	n := uint64(activeNodes)
	v := (limit + n - 1) / n
	if v < 1 {
		v = 1
	}
	return v
}
