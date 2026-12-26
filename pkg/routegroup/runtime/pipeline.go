package runtime

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go-voy/pkg/controlplane/pricing"
	"go-voy/pkg/routegroup"
	"go-voy/pkg/routes"
)

const (
	// TraceKeep retains the most recent 60 route traces in the live ring buffer.
	TraceKeep = 60
	// BusyLoadThreshold classifies a seat as "busy" when reported load exceeds this ratio.
	BusyLoadThreshold = 0.85
	// TokenDecayHalfLife is the 1-hour sliding decay half-life for Seat.Tokens.
	TokenDecayHalfLife = 1 * time.Hour
)

// CandidateSource represents one concrete upstream provider/cluster/credential/model
// discovered from RuntimeSnapshot (or Control Plane config for Dry-Run).
type CandidateSource struct {
	Pool              string
	Target            string
	Cluster           string
	Provider          string
	BaseURL           string
	APIStyle          string
	CredentialSecret  string
	Model             string // requested/advertised model ID
	UpstreamModel     string // actual upstream model name
	SupportsStreaming bool
	Weight            float64
	AccountCap        int     // optional per-account MaxConcurrency
	BusyLoad          float64 // optional reported load 0..1
	Free              bool
	FreePlan          bool
	Lead              bool
	Account           bool
	Known             bool
	Learns            bool
	Used              float64
	WeekLow           bool
	Soon              []time.Time
	Unreached         int
	Lost              time.Time
	Lapse             time.Time
	Lapsing           float64
	Pace              float64
	Credits           bool
	CreditsLast       bool // user preference: spend extra credits only last
	Trial             bool
	First             bool
	Left              float64
	LeftIn            string
	Window            int
	Aside             bool // demoted aside due to low-quota alert
}

// PlannedCandidate is one ranked candidate produced by Engine.PlanGroupFor.
type PlannedCandidate struct {
	SeatKey           string // stable key: "<provider>/<credential>/<model>"
	Member            string // original member ref: "<provider>/<model>[:effort]"
	Effort            string
	Pool              string
	Target            string
	Cluster           string
	Provider          string
	BaseURL           string
	APIStyle          string
	CredentialID      string
	Model             string
	UpstreamModel     string
	SupportsStreaming bool
	MemberCap         int
	AccountCap        int
	Bucket            string // ready | busy | resting | credits_last | lack | lack_resting | gone
	Reason            string
	Weight            float64
	Cost              float64
	CacheCost         float64
	PeakApplied       bool
	TTFTMs            float64
	TPS               float64
	Window            int
	SunkSeq           uint64
	RestUntil         time.Time
	Aside             bool
	StandInOut        bool
}

// PlanRequest carries all inputs needed to plan a RouteGroup decision.
type PlanRequest struct {
	Group           *routegroup.Group
	AllGroups       map[string]*routegroup.Group
	Sources         []CandidateSource
	Match           routegroup.MatchInput
	Signal          TurnSignal
	SessionKey      string
	RequestBytes    int64
	Untimed         bool
	Dry             bool // true = routes.Peek zero-side-effect dry-run
}

// PlanOutcome contains the ordered candidates, rule/affinity decisions, and trace preview.
type PlanOutcome struct {
	Strategy      string
	Matched       []string
	Rule          *routegroup.Rule
	RuleTrace     *routegroup.RuleTrace
	AffinityTrace *routegroup.AffinityTrace
	StrictLocked  bool
	StrictError   string
	Candidates    []PlannedCandidate
	Skipped       []routegroup.WeighedSeat
	Weighed       []routegroup.WeighedSeat
}

// Engine is the complete L3 runtime orchestrator integrating L1 strategies, L2 rules,
// pricing.Engine (for Cheapest & peakBehind), SpeedTracker, RestTracker, SinkTracker,
// AffinityTracker, LaneManager, TurnRuleManager, AdvisorReviewer, and TraceRing.
type Engine struct {
	Pricing  *pricing.Engine
	Speeds   *SpeedTracker
	Rests    *RestTracker
	Sinks    *SinkTracker
	Affinity *AffinityTracker
	Lanes    *LaneManager
	Turns    *TurnRuleManager
	Reviewer *AdvisorReviewer
	Traces   *TraceRing

	tokMu     sync.Mutex
	tokCounts map[string]decayedTokens
	now       func() time.Time
}

type decayedTokens struct {
	tokens    float64
	updatedAt time.Time
}

// Options configures a runtime.Engine.
type Options struct {
	Pricing          *pricing.Engine
	KV               SharedKV
	AffinityFilePath string
	RestsFilePath    string
	Classifier       ClassifierFunc
	ReviewCaller     ReviewCaller
}

// NewEngine creates an initialized L3 Engine.
func NewEngine(opts Options) *Engine {
	pe := opts.Pricing
	if pe == nil {
		pe = pricing.NewEngine(nil)
	}
	return &Engine{
		Pricing:   pe,
		Speeds:    NewSpeedTracker(),
		Rests:     NewRestTracker(opts.RestsFilePath, opts.KV),
		Sinks:     NewSinkTracker(),
		Affinity:  NewAffinityTracker(opts.AffinityFilePath, opts.KV),
		Lanes:     NewLaneManager(opts.KV),
		Turns:     NewTurnRuleManager(opts.KV, opts.Classifier),
		Reviewer:  NewAdvisorReviewer(opts.ReviewCaller),
		Traces:    NewTraceRing(TraceKeep),
		tokCounts: make(map[string]decayedTokens),
		now:       time.Now,
	}
}

// RecordTokens adds exponentially-decayed token volume (half-life 1h) for Seat.Tokens.
func (e *Engine) RecordTokens(seatKey string, tokens int64) {
	if e == nil || seatKey == "" || tokens <= 0 {
		return
	}
	now := e.now()
	e.tokMu.Lock()
	defer e.tokMu.Unlock()
	cur := e.tokCounts[seatKey]
	if !cur.updatedAt.IsZero() {
		dt := now.Sub(cur.updatedAt)
		if dt > 0 {
			cur.tokens *= math.Pow(2.0, -float64(dt)/float64(TokenDecayHalfLife))
		}
	}
	cur.tokens += float64(tokens)
	cur.updatedAt = now
	e.tokCounts[seatKey] = cur
}

func (e *Engine) recentTokens(seatKey string) float64 {
	if e == nil || seatKey == "" {
		return 0
	}
	now := e.now()
	e.tokMu.Lock()
	defer e.tokMu.Unlock()
	cur, ok := e.tokCounts[seatKey]
	if !ok {
		return 0
	}
	dt := now.Sub(cur.updatedAt)
	if dt > 0 {
		return cur.tokens * math.Pow(2.0, -float64(dt)/float64(TokenDecayHalfLife))
	}
	return cur.tokens
}

// PlanGroupFor executes the exact Magpie scheduling pipeline:
//   Pause -> Turn Rule/Classifier -> planLevel (recursive nested + weighRouted)
//   -> standInsOut -> jumpFirst -> peakBehind -> sinkPlanned -> asides -> restLast(7-bucket)
//   -> Affinity (with MoveRound / ProbeKept).
func (e *Engine) PlanGroupFor(ctx context.Context, req PlanRequest) PlanOutcome {
	g := req.Group
	if g == nil {
		return PlanOutcome{}
	}
	now := req.Match.Now
	if now.IsZero() {
		now = e.now()
		req.Match.Now = now
	}

	// Step 1 & 2: Pause rules (every request) + Turn routing rules & classifier.
	activeRule, ruleTrace, windowEnded := e.Turns.Evaluate(ctx, g, req.SessionKey, req.Match, req.Signal, req.Dry)

	effectiveStrategy := g.EffectiveRouting()
	if activeRule != nil && strings.TrimSpace(activeRule.Routing) != "" {
		effectiveStrategy = routes.Resolve(activeRule.Routing).Name
	}

	// Build available "provider/model" catalog for dynamic Match expansion.
	availModels := collectAvailableModels(req.Sources)
	_, matchedDyn := routegroup.ResolveDynamicMembers(g, availModels)

	var pausedMap map[string]string
	if ruleTrace != nil {
		pausedMap = ruleTrace.PausedMembers
	}

	// Step 3: Recursive planLevel expansion (with cycle truncation).
	var skipped []routegroup.WeighedSeat
	visited := map[string]bool{g.ID: true}

	// If activeRule specifies Members, plan over those members; else plan over group members.
	var membersOverride []string
	if activeRule != nil && len(activeRule.Members) > 0 {
		membersOverride = activeRule.Members
	} else if effectiveStrategy == "manual" && strings.TrimSpace(g.Pick) != "" {
		membersOverride = []string{g.Pick}
	}

	planned, seats := e.planLevel(g, effectiveStrategy, membersOverride, req, availModels, pausedMap, visited, &skipped)

	// SmallFirst pre-filter: filter out members whose known Window < PromptTokens (keep fallback if all filtered).
	if effectiveStrategy == "small_first" && req.Match.PromptTokens > 0 && len(planned) > 1 {
		var fits []PlannedCandidate
		var tooSmall []PlannedCandidate
		for _, c := range planned {
			if c.Window > 0 && int64(c.Window) < req.Match.PromptTokens {
				tooSmall = append(tooSmall, c)
			} else {
				fits = append(fits, c)
			}
		}
		if len(fits) > 0 {
			planned = append(fits, tooSmall...)
		}
	}

	// Step 4: Group post-order chain (strict Magpie order!):
	// 4a. standInsOut: drop non-stand-in members unless they are already first.
	planned = applyStandInsOut(planned, &skipped)
	// 4b. jumpFirst: move Group.First (account or "member:<ref>") to front preserving relative order.
	planned = applyJumpFirst(g.First, planned)
	// 4c. peakBehind: move candidates currently in provider peak pricing behind off-peak candidates.
	planned = applyPeakBehind(planned)
	// 4d. sinkPlanned: stably demote recently 429-sunk candidates by monotonic sink sequence.
	if g.SinkEnabled() {
		planned = e.applySinkPlanned(planned)
	}
	// 4e. append asides: move low-quota-alerted aside candidates to the tail.
	planned = applyAsidesLast(planned)
	// 4f. restLast: exact 7-bucket stable partition!
	planned = applyRestLast7Buckets(planned)

	// Step 5: Session Affinity reordering.
	poolName := "group/" + g.ID
	if req.Dry {
		poolName = routes.Peek(poolName)
	}
	keepIdx, strictLocked, affTrace := e.Affinity.Decide(
		g, poolName, req.SessionKey, req.Signal.SameTurn, windowEnded, planned, seats, req.Dry,
	)
	out := PlanOutcome{
		Strategy:      effectiveStrategy,
		Matched:       matchedDyn,
		Rule:          activeRule,
		RuleTrace:     ruleTrace,
		AffinityTrace: affTrace,
		StrictLocked:  strictLocked,
		Skipped:       skipped,
	}
	if keepIdx == -2 {
		out.StrictError = "strict affinity seat was removed from group; please start a new session"
		return out
	}
	if keepIdx > 0 && keepIdx < len(planned) {
		kept := planned[keepIdx]
		reordered := make([]PlannedCandidate, 0, len(planned))
		reordered = append(reordered, kept)
		for i, c := range planned {
			if i != keepIdx {
				reordered = append(reordered, c)
			}
		}
		planned = reordered
	}

	out.Candidates = planned
	out.Weighed = toWeighedSeats(planned)
	return out
}

// planLevel recursively resolves members of g (supporting nested group/<id> with
// cycle truncation, Within strategy inheritance, and firstAwake sub-plan representative).
func (e *Engine) planLevel(
	g *routegroup.Group,
	strategyName string,
	membersOverride []string,
	req PlanRequest,
	availModels []string,
	paused map[string]string,
	visited map[string]bool,
	skipped *[]routegroup.WeighedSeat,
) ([]PlannedCandidate, []routes.Seat) {
	members := membersOverride
	if len(members) == 0 {
		members, _ = routegroup.ResolveDynamicMembers(g, availModels)
	}

	type subBlock struct {
		rep  PlannedCandidate
		seat routes.Seat
		list []PlannedCandidate
	}
	var blocks []subBlock
	strat := routes.Resolve(strategyName)

	for _, rawMember := range members {
		m := strings.TrimSpace(rawMember)
		if m == "" {
			continue
		}
		// Check soft Off
		if g.IsOff(m) {
			*skipped = append(*skipped, routegroup.WeighedSeat{Member: m, Bucket: "off", Reason: "soft_disabled"})
			continue
		}
		// Check Pause rule
		if pauseReason := pauseReasonFor(paused, m); pauseReason != "" {
			*skipped = append(*skipped, routegroup.WeighedSeat{Member: m, Bucket: "paused", Reason: "pause:" + pauseReason})
			continue
		}

		ref := routegroup.ParseMemberRef(m)
		if ref.IsGroup {
			// Nested group expansion with cycle truncation!
			if visited[ref.GroupID] {
				*skipped = append(*skipped, routegroup.WeighedSeat{Member: m, Bucket: "off", Reason: "cycle_truncated"})
				continue
			}
			child := lookupNestedGroup(req.AllGroups, g.TeamID, ref.GroupID)
			if child == nil || child.Disabled {
				*skipped = append(*skipped, routegroup.WeighedSeat{Member: m, Bucket: "gone", Reason: "nested_group_unavailable"})
				continue
			}
			childVisited := cloneVisited(visited)
			childVisited[child.ID] = true
			childStrat := child.Within(strategyName)
			childPaused := routegroup.PausedOut(child, req.Match)
			childList, childSeats := e.planLevel(child, childStrat, nil, req, availModels, childPaused, childVisited, skipped)
			if len(childList) == 0 {
				continue
			}
			// If child has independent routing, pick its firstAwake representative to compete in parent pool.
			if strings.TrimSpace(child.Routing) != "" || !routes.IsPooled(strategyName) {
				repIdx := firstAwakeIndex(childList)
				repSeat := childSeats[repIdx]
				repSeat.Weight = g.WeightFor(m)
				blocks = append(blocks, subBlock{
					rep:  childList[repIdx],
					seat: repSeat,
					list: childList,
				})
			} else {
				// Pooled child inheriting parent strategy flattens directly into parent pool.
				for i := range childList {
					blocks = append(blocks, subBlock{
						rep:  childList[i],
						seat: childSeats[i],
						list: []PlannedCandidate{childList[i]},
					})
				}
			}
			continue
		}

		// Concrete member: match against available CandidateSources.
		matchedSrcs := matchCandidateSources(g, ref, req.Sources)
		if len(matchedSrcs) == 0 {
			*skipped = append(*skipped, routegroup.WeighedSeat{
				Member:   m,
				Provider: ref.Provider,
				Model:    ref.Model,
				Bucket:   "lack",
				Reason:   "no_matching_provider_target",
			})
			continue
		}
		for _, src := range matchedSrcs {
			pc, seat := e.weighCandidate(g, m, ref.Effort, src, strat, req)
			blocks = append(blocks, subBlock{
				rep:  pc,
				seat: seat,
				list: []PlannedCandidate{pc},
			})
		}
	}

	if len(blocks) == 0 {
		return nil, nil
	}

	// Run L1 strategy kernel on representative seats (using Peek in dry-run!).
	repSeats := make([]routes.Seat, len(blocks))
	for i, b := range blocks {
		repSeats[i] = b.seat
	}
	poolName := "group/" + g.ID
	if req.Dry {
		poolName = routes.Peek(poolName)
	}
	order := routes.Apply(strat, poolName, repSeats)

	var flatCands []PlannedCandidate
	var flatSeats []routes.Seat
	for _, idx := range order {
		blk := blocks[idx]
		for _, pc := range blk.list {
			flatCands = append(flatCands, pc)
			flatSeats = append(flatSeats, blk.seat)
		}
	}
	return flatCands, flatSeats
}

// weighCandidate projects one CandidateSource into (PlannedCandidate, routes.Seat),
// computing expensive attributes ONLY when Strategy feature flags require them.
func (e *Engine) weighCandidate(
	g *routegroup.Group,
	member string,
	effort string,
	src CandidateSource,
	strat routes.Strategy,
	req PlanRequest,
) (PlannedCandidate, routes.Seat) {
	seatKey := fmt.Sprintf("%s/%s/%s", strings.ToLower(src.Provider), src.CredentialSecret, strings.ToLower(src.UpstreamModel))
	weight := g.WeightFor(member)
	if weight == 1.0 && src.Weight > 0 {
		weight = src.Weight
	}

	// Check rest status (account-level & model-level).
	restEntry, isResting := e.Rests.Check(src.Provider, src.CredentialSecret, src.UpstreamModel)
	bucket := "ready"
	reason := ""
	switch {
	case isResting && restEntry.SignedOut:
		bucket = "gone"
		reason = string(restEntry.Kind)
	case isResting && restEntry.ModelLack:
		bucket = "lack_resting"
		reason = string(restEntry.Kind)
	case isResting:
		bucket = "resting"
		reason = string(restEntry.Kind)
	case src.CreditsLast && src.Credits && src.Known && src.Used >= routes.SpentShare:
		bucket = "credits_last"
		reason = "credits_last"
	case src.BusyLoad >= BusyLoadThreshold:
		bucket = "busy"
		reason = fmt.Sprintf("busy_load_%.2f", src.BusyLoad)
	}

	seat := routes.Seat{
		Key:       seatKey,
		Account:   src.Account,
		Known:     src.Known,
		Learns:    src.Learns,
		Used:      src.Used,
		WeekLow:   src.WeekLow,
		Soon:      src.Soon,
		Unreached: src.Unreached,
		Lost:      src.Lost,
		Lapse:     src.Lapse,
		Lapsing:   src.Lapsing,
		Pace:      src.Pace,
		Weight:    weight,
		Resting:   isResting,
		Spent:     isResting && (restEntry.Kind == FailCredit || restEntry.Kind == FailQuota),
		FreePlan:  src.FreePlan,
		Credits:   src.Credits,
		Trial:     src.Trial,
		First:     src.First,
		Lead:      src.Lead,
		Untimed:   req.Untimed,
		Left:      src.Left,
		LeftIn:    src.LeftIn,
	}

	if strat.ByUse {
		seat.Tokens = e.recentTokens(seatKey)
	}

	var ttftMs, tps float64
	if strat.BySpeed || req.Dry {
		t, tp, up, fresh := e.Speeds.Snapshot(seatKey, req.RequestBytes)
		if fresh {
			ttftMs = t
			tps = tp
			seat.TTFT = t
			seat.TPS = tp
			seat.Upload = up
		}
	}

	// Real-time price & peak check (always check peak for peakBehind; full price when ByPrice/ByFree/Dry).
	var costTotal, cacheCost float64
	var peakApplied bool
	if e.Pricing != nil {
		needPrice := strat.ByPrice || strat.ByFree || req.Dry
		if needPrice {
			tariff := e.Pricing.Resolve(pricing.ResolveRequest{
				Provider:   src.Provider,
				BaseURL:    src.BaseURL,
				Model:      src.Model,
				Served:     src.UpstreamModel,
				OccurredAt: req.Match.Now,
			})
			if tariff.Found {
				costTotal = tariff.Price.Input + tariff.Price.Output
				cacheCost = tariff.Price.CacheRead
				peakApplied = tariff.PeakFactor > 1.0
				seat.Priced = true
				seat.Cost = costTotal
				seat.CacheCost = cacheCost
				if tariff.Source == "free" || (costTotal == 0 && src.Free) {
					seat.Free = true
				}
			}
		} else {
			if rule := pricing.DefaultPeakRuleForProvider(src.Provider); rule != "" {
				if pf, hit := pricing.PeakMultiplier(rule, req.Match.Now); hit && pf > 1.0 {
					peakApplied = true
				}
			}
		}
	}
	if src.Free {
		seat.Free = true
	}

	window := src.Window
	if strat.ByWindow || window > 0 {
		if window <= 0 {
			window = inferModelContextWindow(src.UpstreamModel)
		}
		seat.Window = window
	}

	pc := PlannedCandidate{
		SeatKey:           seatKey,
		Member:            member,
		Effort:            effort,
		Pool:              src.Pool,
		Target:            src.Target,
		Cluster:           src.Cluster,
		Provider:          src.Provider,
		BaseURL:           src.BaseURL,
		APIStyle:          src.APIStyle,
		CredentialID:      src.CredentialSecret,
		Model:             src.Model,
		UpstreamModel:     src.UpstreamModel,
		SupportsStreaming: src.SupportsStreaming,
		MemberCap:         g.Caps[member],
		AccountCap:        src.AccountCap,
		Bucket:            bucket,
		Reason:            reason,
		Weight:            weight,
		Cost:              costTotal,
		CacheCost:         cacheCost,
		PeakApplied:       peakApplied,
		TTFTMs:            ttftMs,
		TPS:               tps,
		Window:            window,
		SunkSeq:           e.Sinks.Seq(seatKey),
		RestUntil:         restEntry.Until,
		Aside:             src.Aside,
		StandInOut:        g.IsStandInOut(member),
	}
	return pc, seat
}

// ---------- Post-Order Pipeline Helpers ----------

func applyStandInsOut(in []PlannedCandidate, skipped *[]routegroup.WeighedSeat) []PlannedCandidate {
	if len(in) <= 1 {
		return in
	}
	out := make([]PlannedCandidate, 0, len(in))
	for i, c := range in {
		if i > 0 && c.StandInOut {
			*skipped = append(*skipped, routegroup.WeighedSeat{
				Member:   c.Member,
				Provider: c.Provider,
				Model:    c.UpstreamModel,
				Bucket:   "off",
				Reason:   "stand_in_excluded",
			})
			continue
		}
		out = append(out, c)
	}
	return out
}

func applyJumpFirst(firstSpec string, in []PlannedCandidate) []PlannedCandidate {
	firstSpec = strings.TrimSpace(firstSpec)
	if firstSpec == "" || len(in) <= 1 {
		return in
	}
	isMemberPrefix := strings.HasPrefix(firstSpec, "member:")
	target := strings.TrimPrefix(firstSpec, "member:")

	var front, back []PlannedCandidate
	for _, c := range in {
		match := false
		if isMemberPrefix {
			match = strings.EqualFold(c.Member, target)
		} else {
			acctCombo := c.Provider + "/" + c.CredentialID
			match = strings.EqualFold(acctCombo, target) || strings.EqualFold(c.SeatKey, target) || strings.EqualFold(c.Member, target)
		}
		if match {
			front = append(front, c)
		} else {
			back = append(back, c)
		}
	}
	if len(front) == 0 || len(back) == 0 {
		return in
	}
	return append(front, back...)
}

func applyPeakBehind(in []PlannedCandidate) []PlannedCandidate {
	if len(in) <= 1 {
		return in
	}
	var offPeak, onPeak []PlannedCandidate
	for _, c := range in {
		if c.PeakApplied {
			onPeak = append(onPeak, c)
		} else {
			offPeak = append(offPeak, c)
		}
	}
	if len(offPeak) == 0 || len(onPeak) == 0 {
		return in
	}
	return append(offPeak, onPeak...)
}

func (e *Engine) applySinkPlanned(in []PlannedCandidate) []PlannedCandidate {
	if len(in) <= 1 {
		return in
	}
	out := append([]PlannedCandidate(nil), in...)
	sort.SliceStable(out, func(i, j int) bool {
		si, sj := out[i].SunkSeq, out[j].SunkSeq
		if (si == 0) != (sj == 0) {
			return si == 0
		}
		if si != sj {
			return si < sj
		}
		return false
	})
	return out
}

func applyAsidesLast(in []PlannedCandidate) []PlannedCandidate {
	if len(in) <= 1 {
		return in
	}
	var normal, aside []PlannedCandidate
	for _, c := range in {
		if c.Aside {
			aside = append(aside, c)
		} else {
			normal = append(normal, c)
		}
	}
	if len(aside) == 0 {
		return in
	}
	return append(normal, aside...)
}

// applyRestLast7Buckets stably partitions candidates into the exact 7 priority buckets:
//   1. ready -> 2. busy -> 3. resting -> 4. credits_last -> 5. lack -> 6. lack_resting -> 7. gone
func applyRestLast7Buckets(in []PlannedCandidate) []PlannedCandidate {
	if len(in) <= 1 {
		return in
	}
	buckets := make([][]PlannedCandidate, 7)
	for _, c := range in {
		idx := bucketRank(c.Bucket)
		buckets[idx] = append(buckets[idx], c)
	}
	out := make([]PlannedCandidate, 0, len(in))
	for _, b := range buckets {
		out = append(out, b...)
	}
	return out
}

func bucketRank(b string) int {
	switch b {
	case "ready":
		return 0
	case "busy":
		return 1
	case "resting":
		return 2
	case "credits_last":
		return 3
	case "lack":
		return 4
	case "lack_resting":
		return 5
	case "gone":
		return 6
	default:
		return 0
	}
}

// ProbeOneIndex picks the single earliest-recovering resting candidate when all
// ready candidates failed, avoiding hammering every resting account at once.
func ProbeOneIndex(candidates []PlannedCandidate) int {
	bestIdx := -1
	var earliest time.Time
	for i, c := range candidates {
		if c.Bucket != "resting" && c.Bucket != "lack_resting" {
			continue
		}
		if bestIdx < 0 || c.RestUntil.Before(earliest) {
			bestIdx = i
			earliest = c.RestUntil
		}
	}
	return bestIdx
}

// ---------- Dry-Run & Historical Replay ----------

// DryRun executes PlanGroupFor with dry=true (routes.Peek, zero state mutations).
func (e *Engine) DryRun(ctx context.Context, draft *routegroup.Group, allGroups map[string]*routegroup.Group, sources []CandidateSource, in routegroup.MatchInput) routegroup.DryRunResult {
	if in.Now.IsZero() {
		in.Now = e.now()
	}
	outcome := e.PlanGroupFor(ctx, PlanRequest{
		Group:     draft,
		AllGroups: allGroups,
		Sources:   sources,
		Match:     in,
		Dry:       true,
	})
	return routegroup.DryRunResult{
		GroupID:       draft.ID,
		Strategy:      outcome.Strategy,
		EffectiveTime: in.Now.UTC().Format(time.RFC3339),
		Matched:       outcome.Matched,
		Rule:          outcome.RuleTrace,
		Order:         outcome.Weighed,
		Skipped:       outcome.Skipped,
	}
}

// Replay re-simulates up to 300 historical RouteTraces (last 7 days) against draft,
// flagging entries whose rules depend on unsaved body/classifier/folder as Unsure.
func (e *Engine) Replay(ctx context.Context, draft *routegroup.Group, allGroups map[string]*routegroup.Group, sources []CandidateSource, traces []routegroup.RouteTrace) routegroup.ReplayResult {
	res := routegroup.ReplayResult{
		GroupID:      draft.ID,
		OriginalDist: make(map[string]int),
		NewDist:      make(map[string]int),
	}
	hasIntent := routegroup.HasIntentRules(draft)
	hasWords := false
	hasFolders := false
	for _, r := range draft.Rules {
		if !r.Disabled {
			if len(r.Words) > 0 {
				hasWords = true
			}
			if len(r.Folders) > 0 || len(r.ExceptFolders) > 0 {
				hasFolders = true
			}
		}
	}

	limit := len(traces)
	if limit > 300 {
		limit = 300
	}
	for i := 0; i < limit; i++ {
		tr := traces[i]
		in := routegroup.MatchInput{
			Now:          tr.OccurredAt,
			Agent:        tr.Agent,
			Folder:       tr.Folder,
			PromptTokens: tr.PromptTokens,
			HasImage:     tr.HasImage,
			HasTools:     tr.HasTools,
			Compact:      tr.Compact,
		}
		if tr.Rule != nil && tr.Rule.Intent != "" {
			in.Intent = tr.Rule.Intent
			in.IntentConf = tr.Rule.IntentConf
		}
		outcome := e.PlanGroupFor(ctx, PlanRequest{
			Group:     draft,
			AllGroups: allGroups,
			Sources:   sources,
			Match:     in,
			Dry:       true,
		})
		newMember := ""
		if len(outcome.Candidates) > 0 {
			newMember = outcome.Candidates[0].Member
		}
		origRule := ""
		if tr.Rule != nil {
			origRule = tr.Rule.RuleName
			if origRule == "" {
				origRule = tr.Rule.RuleID
			}
		}
		newRule := ""
		if outcome.RuleTrace != nil {
			newRule = outcome.RuleTrace.RuleName
			if newRule == "" {
				newRule = outcome.RuleTrace.RuleID
			}
		}
		unsure := ""
		switch {
		case hasIntent && in.Intent == "":
			unsure = "intent"
		case hasWords:
			unsure = "words"
		case hasFolders && tr.Folder == "":
			unsure = "folder"
		}
		origMember := tr.SelectedMember
		changed := origMember != newMember || origRule != newRule
		if changed {
			res.ChangedCount++
		}
		if unsure != "" {
			res.UnsureCount++
		}
		if origMember != "" {
			res.OriginalDist[origMember]++
		}
		if newMember != "" {
			res.NewDist[newMember]++
		}
		res.Items = append(res.Items, routegroup.ReplayItem{
			TraceID:        tr.TraceID,
			OccurredAt:     tr.OccurredAt,
			PromptTokens:   tr.PromptTokens,
			OriginalMember: origMember,
			OriginalRule:   origRule,
			NewMember:      newMember,
			NewRule:        newRule,
			Changed:        changed,
			Unsure:         unsure,
		})
	}
	res.TotalTraces = len(res.Items)
	return res
}

// ---------- Live Trace Ring & SSE Fan-Out ----------

// TraceRing retains the last capacity (60) RouteTraces and pushes incremental updates
// to SSE subscribers using monotonically increasing Seq numbers.
type TraceRing struct {
	mu       sync.RWMutex
	capacity int
	seq      atomic.Uint64
	items    []routegroup.RouteTrace
	subs     map[chan routegroup.RouteTrace]struct{}
}

// NewTraceRing constructs a TraceRing.
func NewTraceRing(capacity int) *TraceRing {
	if capacity <= 0 {
		capacity = TraceKeep
	}
	return &TraceRing{
		capacity: capacity,
		items:    make([]routegroup.RouteTrace, 0, capacity),
		subs:     make(map[chan routegroup.RouteTrace]struct{}),
	}
}

// Push records a trace and broadcasts it non-blockingly to all SSE listeners.
func (r *TraceRing) Push(tr routegroup.RouteTrace) routegroup.RouteTrace {
	if r == nil {
		return tr
	}
	if tr.Seq == 0 {
		tr.Seq = r.seq.Add(1)
	}
	r.mu.Lock()
	r.items = append(r.items, tr)
	if len(r.items) > r.capacity {
		r.items = r.items[len(r.items)-r.capacity:]
	}
	for ch := range r.subs {
		select {
		case ch <- tr:
		default:
		}
	}
	r.mu.Unlock()
	return tr
}

// Snapshot returns recent traces filtered by optional teamID, groupID, and afterSeq.
func (r *TraceRing) Snapshot(teamID, groupID string, afterSeq uint64) []routegroup.RouteTrace {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []routegroup.RouteTrace
	for _, tr := range r.items {
		if tr.Seq <= afterSeq {
			continue
		}
		if teamID != "" && tr.TeamID != "" && tr.TeamID != teamID {
			continue
		}
		if groupID != "" && tr.GroupID != groupID {
			continue
		}
		out = append(out, tr)
	}
	return out
}

// Subscribe registers an SSE subscriber channel and returns an unsubscribe cleanup function.
func (r *TraceRing) Subscribe() (<-chan routegroup.RouteTrace, func()) {
	ch := make(chan routegroup.RouteTrace, 32)
	r.mu.Lock()
	r.subs[ch] = struct{}{}
	r.mu.Unlock()
	return ch, func() {
		r.mu.Lock()
		delete(r.subs, ch)
		close(ch)
		r.mu.Unlock()
	}
}

// ---------- Internal Helpers ----------

func collectAvailableModels(sources []CandidateSource) []string {
	seen := make(map[string]struct{}, len(sources))
	var out []string
	for _, s := range sources {
		if s.Provider == "" || s.Model == "" {
			continue
		}
		ref := s.Provider + "/" + s.Model
		if _, dup := seen[ref]; !dup {
			seen[ref] = struct{}{}
			out = append(out, ref)
		}
	}
	sort.Strings(out)
	return out
}

func pauseReasonFor(paused map[string]string, member string) string {
	if len(paused) == 0 {
		return ""
	}
	if r, ok := paused[member]; ok {
		return r
	}
	if r, ok := paused["*"]; ok {
		return r
	}
	return ""
}

func lookupNestedGroup(all map[string]*routegroup.Group, teamID, id string) *routegroup.Group {
	if len(all) == 0 {
		return nil
	}
	var fallback *routegroup.Group
	for _, g := range all {
		if g == nil || !strings.EqualFold(g.ID, id) {
			continue
		}
		if g.TeamID == teamID {
			return g
		}
		if g.TeamID == "" && fallback == nil {
			fallback = g
		}
	}
	return fallback
}

func cloneVisited(v map[string]bool) map[string]bool {
	cp := make(map[string]bool, len(v)+1)
	for k, val := range v {
		cp[k] = val
	}
	return cp
}

func firstAwakeIndex(list []PlannedCandidate) int {
	for i, c := range list {
		if c.Bucket == "ready" || c.Bucket == "busy" {
			return i
		}
	}
	return 0
}

func matchCandidateSources(g *routegroup.Group, ref routegroup.MemberRef, sources []CandidateSource) []CandidateSource {
	var out []CandidateSource
	for _, src := range sources {
		if !g.AllowsAccount(src.Provider, src.CredentialSecret) {
			continue
		}
		if ref.Provider != "" && !strings.EqualFold(src.Provider, ref.Provider) {
			continue
		}
		if ref.Model != "" && ref.Model != "*" {
			if !strings.EqualFold(src.Model, ref.Model) && !strings.EqualFold(src.UpstreamModel, ref.Model) && src.Model != "*" {
				continue
			}
		}
		cp := src
		if cp.UpstreamModel == "" || cp.UpstreamModel == "*" {
			cp.UpstreamModel = ref.Model
		}
		if cp.Model == "" || cp.Model == "*" {
			cp.Model = ref.Model
		}
		out = append(out, cp)
	}
	// Deterministic ordering across targets
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Provider != out[j].Provider {
			return out[i].Provider < out[j].Provider
		}
		if out[i].Target != out[j].Target {
			return out[i].Target < out[j].Target
		}
		return out[i].CredentialSecret < out[j].CredentialSecret
	})
	return out
}

func toWeighedSeats(cands []PlannedCandidate) []routegroup.WeighedSeat {
	out := make([]routegroup.WeighedSeat, len(cands))
	for i, c := range cands {
		ws := routegroup.WeighedSeat{
			Member:       c.Member,
			Provider:     c.Provider,
			Model:        c.UpstreamModel,
			Cluster:      c.Cluster,
			CredentialID: c.CredentialID,
			Bucket:       c.Bucket,
			Reason:       c.Reason,
			Weight:       c.Weight,
			Cost:         c.Cost,
			PeakApplied:  c.PeakApplied,
			TTFTMs:       c.TTFTMs,
			TPS:          c.TPS,
			Window:       c.Window,
			SunkSeq:      c.SunkSeq,
		}
		if !c.RestUntil.IsZero() {
			ws.RestUntil = c.RestUntil.UTC().Format(time.RFC3339)
		}
		out[i] = ws
	}
	return out
}

func inferModelContextWindow(model string) int {
	m := strings.ToLower(model)
	switch {
	case strings.Contains(m, "gemini-2.5"), strings.Contains(m, "gemini-1.5"):
		return 1_000_000
	case strings.Contains(m, "gpt-5"), strings.Contains(m, "gpt-4.1"):
		return 400_000
	case strings.Contains(m, "claude"):
		return 200_000
	case strings.Contains(m, "deepseek"), strings.Contains(m, "gpt-4o"), strings.Contains(m, "o3"), strings.Contains(m, "o4"):
		return 128_000
	default:
		return 64_000
	}
}

// Keep unused slices import satisfied if needed in future helpers.
var _ = slices.Contains[[]string, string]
