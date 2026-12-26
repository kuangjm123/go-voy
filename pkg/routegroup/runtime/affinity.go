package runtime

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"time"

	"go-voy/pkg/routegroup"
	"go-voy/pkg/routes"
)

const (
	cacheWorthTokens  = 1024
	defaultCacheCold  = 5 * time.Minute
	longCacheCold     = 1 * time.Hour
	maxAffinitySticks = 4096
	affinityTTL       = 30 * 24 * time.Hour
)

// StickRecord stores the sticky seat and Prompt Cache warmth for one (group, session).
type StickRecord struct {
	SeatKey    string    `json:"seat_key"`
	Member     string    `json:"member"`
	Provider   string    `json:"provider"`
	Model      string    `json:"model"`
	PlacedAt   time.Time `json:"placed_at"`
	LastUsedAt time.Time `json:"last_used_at"`
	CacheRead  int64     `json:"cache_read,omitempty"`
	CacheWrite int64     `json:"cache_write,omitempty"`
	HourCache  bool      `json:"hour_cache,omitempty"`
	HourUntil  time.Time `json:"hour_until,omitempty"`
}

// AffinityTracker manages 5-mode session/turn stickiness, per-provider cache cold
// timers, RoutedAt/BehindAt targeted invalidation, anti-herd opening placeholders,
// debounced JSON persistence (4096 entries / 30d), and optional Redis sharing.
type AffinityTracker struct {
	mu          sync.RWMutex
	sticks      map[string]StickRecord
	opening     map[string]int // seatKey -> in-flight opening session count (anti-herd)
	persistPath string
	kv          SharedKV
	now         func() time.Time
	flushTimer  *time.Timer
}

// NewAffinityTracker constructs an AffinityTracker and loads persisted sticks if available.
func NewAffinityTracker(persistPath string, kv SharedKV) *AffinityTracker {
	a := &AffinityTracker{
		sticks:      make(map[string]StickRecord, 128),
		opening:     make(map[string]int),
		persistPath: persistPath,
		kv:          kv,
		now:         time.Now,
	}
	if persistPath != "" {
		var loaded map[string]StickRecord
		if err := readJSONFile(persistPath, &loaded); err == nil {
			cutoff := a.now().Add(-affinityTTL)
			for k, v := range loaded {
				if v.LastUsedAt.After(cutoff) {
					a.sticks[k] = v
				}
			}
		}
	}
	return a
}

func stickCompositeKey(groupID, sessionKey string) string {
	return groupID + "|" + sessionKey
}

// ColdAfter returns the provider-specific Prompt Cache expiration threshold.
func ColdAfter(provider string, rec StickRecord, now time.Time) time.Duration {
	if rec.HourCache && now.Before(rec.HourUntil) {
		return longCacheCold
	}
	p := strings.ToLower(strings.TrimSpace(provider))
	switch {
	case strings.Contains(p, "deepseek"), strings.Contains(p, "codex"), strings.Contains(p, "chatgpt"):
		return longCacheCold
	default:
		return defaultCacheCold
	}
}

// OpeningBegin reserves an anti-herd opening placeholder for a brand-new session.
func (a *AffinityTracker) OpeningBegin(seatKey string) func() {
	if a == nil || seatKey == "" {
		return func() {}
	}
	a.mu.Lock()
	a.opening[seatKey]++
	a.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			a.mu.Lock()
			if a.opening[seatKey] > 1 {
				a.opening[seatKey]--
			} else {
				delete(a.opening, seatKey)
			}
			a.mu.Unlock()
		})
	}
}

// OpeningCount returns the number of concurrent new sessions currently opening on seatKey.
func (a *AffinityTracker) OpeningCount(seatKey string) int {
	if a == nil {
		return 0
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.opening[seatKey]
}

// Get retrieves the StickRecord for (groupID, sessionKey).
func (a *AffinityTracker) Get(groupID, sessionKey string) (StickRecord, bool) {
	if a == nil || groupID == "" || sessionKey == "" {
		return StickRecord{}, false
	}
	ck := stickCompositeKey(groupID, sessionKey)
	now := a.now()
	a.mu.RLock()
	rec, ok := a.sticks[ck]
	kv := a.kv
	a.mu.RUnlock()
	if ok && now.Sub(rec.LastUsedAt) <= affinityTTL {
		return rec, true
	}
	if kv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		raw, found, err := kv.Get(ctx, "rg:aff:"+ck)
		cancel()
		if err == nil && found && raw != "" {
			var remote StickRecord
			if json.Unmarshal([]byte(raw), &remote) == nil && now.Sub(remote.LastUsedAt) <= affinityTTL {
				a.mu.Lock()
				a.sticks[ck] = remote
				a.mu.Unlock()
				return remote, true
			}
		}
	}
	return StickRecord{}, false
}

// Stick records a successful candidate for (groupID, sessionKey) and updates
// Prompt Cache / 1h cache renewal state.
func (a *AffinityTracker) Stick(groupID, sessionKey, seatKey, member, provider, model string, cacheRead, cacheWrite, cacheWrite1h int64) {
	if a == nil || groupID == "" || sessionKey == "" || seatKey == "" {
		return
	}
	now := a.now()
	ck := stickCompositeKey(groupID, sessionKey)

	a.mu.Lock()
	prev := a.sticks[ck]
	placedAt := prev.PlacedAt
	if prev.SeatKey != seatKey || placedAt.IsZero() {
		placedAt = now
	}
	hourCache := prev.HourCache && prev.SeatKey == seatKey && now.Before(prev.HourUntil)
	hourUntil := prev.HourUntil
	if cacheWrite1h > 0 {
		hourCache = true
		hourUntil = now.Add(longCacheCold)
	} else if hourCache && cacheRead >= cacheWorthTokens {
		// Full prefix cache hit renews 1h Anthropic cache window.
		hourUntil = now.Add(longCacheCold)
	}

	rec := StickRecord{
		SeatKey:    seatKey,
		Member:     member,
		Provider:   provider,
		Model:      model,
		PlacedAt:   placedAt,
		LastUsedAt: now,
		CacheRead:  cacheRead,
		CacheWrite: cacheWrite,
		HourCache:  hourCache,
		HourUntil:  hourUntil,
	}
	if len(a.sticks) >= maxAffinitySticks {
		a.evictOldestLocked()
	}
	a.sticks[ck] = rec
	kv := a.kv
	a.scheduleFlushLocked()
	a.mu.Unlock()

	if kv != nil {
		if raw, err := json.Marshal(rec); err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
			_ = kv.Set(ctx, "rg:aff:"+ck, string(raw), affinityTTL)
			cancel()
		}
	}
}

// Clear removes a session stick record.
func (a *AffinityTracker) Clear(groupID, sessionKey string) {
	if a == nil || groupID == "" || sessionKey == "" {
		return
	}
	ck := stickCompositeKey(groupID, sessionKey)
	a.mu.Lock()
	delete(a.sticks, ck)
	kv := a.kv
	a.scheduleFlushLocked()
	a.mu.Unlock()
	if kv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		_ = kv.Delete(ctx, "rg:aff:"+ck)
		cancel()
	}
}

// Decide evaluates whether the previous sticky seat should be promoted to the front
// of candidates, returning (keepIndex, strictLocked, trace) and invoking MoveRound/ProbeKept
// callbacks when affinity overrides strategy pick.
func (a *AffinityTracker) Decide(
	g *routegroup.Group,
	poolName string,
	sessionKey string,
	sameTurn bool,
	windowEnded bool,
	candidates []PlannedCandidate,
	seats []routes.Seat,
	dry bool,
) (int, bool, *routegroup.AffinityTrace) {
	if a == nil || g == nil || len(candidates) == 0 {
		return -1, false, nil
	}
	mode := g.Affinity
	tr := &routegroup.AffinityTrace{
		Mode:       mode,
		SessionKey: sessionKey,
		PickedKey:  candidates[0].SeatKey,
	}
	if mode == routegroup.AffinityOff || sessionKey == "" {
		tr.Reason = "off"
		return -1, false, tr
	}
	rec, ok := a.Get(g.ID, sessionKey)
	if !ok {
		tr.Reason = "new_session"
		return -1, false, tr
	}
	tr.CacheReads = rec.CacheRead + rec.CacheWrite
	tr.HourCache = rec.HourCache

	// Time-window rule ended breaks cross-turn affinity.
	if windowEnded && !sameTurn && mode != routegroup.AffinityStrict {
		tr.Reason = "window_ended"
		return -1, false, tr
	}

	// Targeted config invalidation: RoutedAt & BehindAt[member].
	if !sameTurn && mode != routegroup.AffinityStrict {
		if !g.RoutedAt.IsZero() && rec.PlacedAt.Before(g.RoutedAt) {
			tr.Reason = "invalidated_routed_at"
			return -1, false, tr
		}
		if g.BehindAt != nil {
			if bt, has := g.BehindAt[rec.Member]; has && !bt.IsZero() && rec.PlacedAt.Before(bt) {
				tr.Reason = "invalidated_behind_at"
				return -1, false, tr
			}
		}
	}

	// Find sticky seat in candidates.
	keepIdx := -1
	for i, c := range candidates {
		if c.SeatKey == rec.SeatKey {
			keepIdx = i
			break
		}
	}
	if keepIdx < 0 {
		if mode == routegroup.AffinityStrict && g.NoReroute {
			tr.Reason = "strict_removed_no_reroute"
			return -2, true, tr // sentinel: caller returns explicit error asking to start new session
		}
		tr.Reason = "seat_missing"
		return -1, false, tr
	}

	now := a.now()
	coldAfter := ColdAfter(rec.Provider, rec, now)
	isWarm := (rec.CacheRead+rec.CacheWrite) >= cacheWorthTokens && now.Sub(rec.LastUsedAt) <= coldAfter

	keep := false
	strictLocked := false
	switch mode {
	case routegroup.AffinityStrict:
		keep = true
		strictLocked = true
		tr.Reason = "strict"
	case routegroup.AffinitySession:
		if candidates[keepIdx].Bucket == "ready" || candidates[keepIdx].Bucket == "busy" {
			keep = true
			tr.Reason = "session"
		} else {
			tr.Reason = "seat_unavailable"
		}
	case routegroup.AffinityTurn:
		if sameTurn {
			keep = true
			tr.Reason = "turn_hold"
		} else if ColdAfter(rec.Provider, rec, now) >= longCacheCold && isWarm {
			// DeepSeek / long-cache providers retain cross-turn cache exception.
			keep = true
			tr.Reason = "warm_long_cache"
		} else {
			tr.Reason = "new_turn"
		}
	default: // AffinityAuto
		if sameTurn && (candidates[keepIdx].Bucket == "ready" || candidates[keepIdx].Bucket == "busy") {
			keep = true
			tr.Reason = "turn_hold"
		} else if isWarm && (candidates[keepIdx].Bucket == "ready" || candidates[keepIdx].Bucket == "busy") {
			keep = true
			tr.Reason = "warm_cache"
		} else {
			tr.Reason = "cold"
		}
	}

	if !keep {
		return -1, false, tr
	}

	tr.Hit = true
	tr.KeptKey = rec.SeatKey

	// Invoke strategy compensation callbacks when affinity overrides strategy primary pick.
	if !dry && keepIdx != 0 {
		strat := g.EffectiveRouting()
		if strat == "weighted" {
			routes.MoveRoundWithSeats(poolName, candidates[0].SeatKey, candidates[keepIdx].SeatKey, seats)
		} else if strat == "fastest" {
			routes.ProbeKept(poolName)
		}
	}
	return keepIdx, strictLocked, tr
}

func (a *AffinityTracker) evictOldestLocked() {
	var oldestKey string
	var oldestTime time.Time
	for k, v := range a.sticks {
		if oldestKey == "" || v.LastUsedAt.Before(oldestTime) {
			oldestKey = k
			oldestTime = v.LastUsedAt
		}
	}
	if oldestKey != "" {
		delete(a.sticks, oldestKey)
	}
}

func (a *AffinityTracker) scheduleFlushLocked() {
	if a.persistPath == "" {
		return
	}
	if a.flushTimer != nil {
		return
	}
	a.flushTimer = time.AfterFunc(2*time.Second, func() {
		a.mu.Lock()
		a.flushTimer = nil
		cp := make(map[string]StickRecord, len(a.sticks))
		for k, v := range a.sticks {
			cp[k] = v
		}
		path := a.persistPath
		a.mu.Unlock()
		_ = writeJSONAtomic(path, cp)
	})
}
