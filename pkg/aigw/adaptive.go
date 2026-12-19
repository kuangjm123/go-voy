package aigw

import (
	"sync"
	"time"
)

const (
	defaultEWMAAlpha         = 0.2
	defaultColdLatencyMs     = 250.0
	adaptiveErrorPenaltyMult = 5.0
)

type adaptiveKey struct {
	pool   string
	target string
	model  string
}

type adaptiveStat struct {
	ewmaLatencyMs float64
	ewmaErrorRate float64
	samples       int64
}

// AdaptiveTracker maintains per-(pool, target, model) EWMA latency and error
// rate statistics for AI-native adaptive routing.
type AdaptiveTracker struct {
	mu    sync.RWMutex
	alpha float64
	stats map[adaptiveKey]*adaptiveStat
}

// NewAdaptiveTracker creates an AdaptiveTracker with smoothing factor alpha
// (defaults to 0.2 when <= 0 or > 1).
func NewAdaptiveTracker(alpha float64) *AdaptiveTracker {
	if alpha <= 0 || alpha > 1 {
		alpha = defaultEWMAAlpha
	}
	return &AdaptiveTracker{
		alpha: alpha,
		stats: make(map[adaptiveKey]*adaptiveStat),
	}
}

// Record updates the EWMA latency (TTFT or total duration) and error rate for
// a (pool, target, model) tuple.
func (t *AdaptiveTracker) Record(pool, target, model string, latency time.Duration, isError bool) {
	if t == nil {
		return
	}
	ms := float64(latency.Microseconds()) / 1000.0
	if ms < 1.0 {
		ms = 1.0
	}
	errVal := 0.0
	if isError {
		errVal = 1.0
	}

	k := adaptiveKey{pool: pool, target: target, model: model}
	t.mu.Lock()
	defer t.mu.Unlock()
	st, ok := t.stats[k]
	if !ok {
		t.stats[k] = &adaptiveStat{
			ewmaLatencyMs: ms,
			ewmaErrorRate: errVal,
			samples:       1,
		}
		return
	}
	st.ewmaLatencyMs = t.alpha*ms + (1.0-t.alpha)*st.ewmaLatencyMs
	st.ewmaErrorRate = t.alpha*errVal + (1.0-t.alpha)*st.ewmaErrorRate
	st.samples++
}

// Score returns a composite routing score (lower is better) and sample count.
// Cold targets with zero samples receive a neutral baseline so they get probed.
func (t *AdaptiveTracker) Score(pool, target, model string) (float64, int64) {
	if t == nil {
		return defaultColdLatencyMs, 0
	}
	k := adaptiveKey{pool: pool, target: target, model: model}
	t.mu.RLock()
	st, ok := t.stats[k]
	if !ok {
		// Fall back to wildcard model stat if per-model stat is absent.
		st, ok = t.stats[adaptiveKey{pool: pool, target: target, model: "*"}]
	}
	if !ok || st.samples == 0 {
		t.mu.RUnlock()
		return defaultColdLatencyMs, 0
	}
	score := st.ewmaLatencyMs * (1.0 + adaptiveErrorPenaltyMult*st.ewmaErrorRate)
	samples := st.samples
	t.mu.RUnlock()
	return score, samples
}
