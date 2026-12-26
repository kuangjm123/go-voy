package runtime

import (
	"math"
	"sync"
	"time"
)

const (
	speedHalfLife  = 20 * time.Minute
	speedStale     = 1 * time.Hour
	speedMost      = 4096
	uploadMinDelta = 100.0 // ms: only include Upload penalty when extra upload time >= 100ms
)

type speedSample struct {
	ttftMs    float64
	ttftW     float64
	tps       float64
	tpsW      float64
	avgBytes  float64
	sizeW     float64
	upBps     float64 // observed upload bytes/sec
	upW       float64
	updatedAt time.Time
}

// SpeedTracker maintains exponentially-decayed TTFT, TPS, request size, and
// upload bandwidth per seat key (half-life 20m, stale after 1h, capped at 4096).
type SpeedTracker struct {
	mu      sync.RWMutex
	entries map[string]*speedSample
	now     func() time.Time
}

// NewSpeedTracker constructs a SpeedTracker.
func NewSpeedTracker() *SpeedTracker {
	return &SpeedTracker{
		entries: make(map[string]*speedSample, 64),
		now:     time.Now,
	}
}

func decayWeight(w float64, dt time.Duration) float64 {
	if w <= 0 || dt <= 0 {
		return w
	}
	return w * math.Pow(2.0, -float64(dt)/float64(speedHalfLife))
}

func updateEWMA(avg, w, x float64, dt time.Duration) (float64, float64) {
	wd := decayWeight(w, dt)
	return (avg*wd + x) / (wd + 1.0), wd + 1.0
}

// Record updates speed metrics for seatKey after a completed timed request.
func (s *SpeedTracker) Record(seatKey string, ttftMs, tps float64, reqBytes int64, uploadMs float64) {
	if s == nil || seatKey == "" {
		return
	}
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()

	st, ok := s.entries[seatKey]
	if !ok {
		if len(s.entries) >= speedMost {
			s.evictOldestLocked()
		}
		st = &speedSample{updatedAt: now}
		s.entries[seatKey] = st
	}
	dt := now.Sub(st.updatedAt)
	if dt < 0 {
		dt = 0
	}
	if ttftMs > 0 && !math.IsNaN(ttftMs) && !math.IsInf(ttftMs, 0) {
		st.ttftMs, st.ttftW = updateEWMA(st.ttftMs, st.ttftW, ttftMs, dt)
	}
	if tps > 0 && !math.IsNaN(tps) && !math.IsInf(tps, 0) {
		st.tps, st.tpsW = updateEWMA(st.tps, st.tpsW, tps, dt)
	}
	if reqBytes > 0 {
		st.avgBytes, st.sizeW = updateEWMA(st.avgBytes, st.sizeW, float64(reqBytes), dt)
		if uploadMs > 0 {
			bps := float64(reqBytes) / (uploadMs / 1000.0)
			if bps > 0 && !math.IsInf(bps, 0) {
				st.upBps, st.upW = updateEWMA(st.upBps, st.upW, bps, dt)
			}
		}
	}
	st.updatedAt = now
}

// Snapshot returns current (ttftMs, tps, uploadPenaltyMs, fresh) for seatKey and request size reqBytes.
// Returns fresh=false if unmeasured or older than speedStale (1h), so Fastest re-probes it.
func (s *SpeedTracker) Snapshot(seatKey string, reqBytes int64) (ttftMs, tps, uploadMs float64, fresh bool) {
	if s == nil || seatKey == "" {
		return 0, 0, 0, false
	}
	now := s.now()
	s.mu.RLock()
	st, ok := s.entries[seatKey]
	if !ok || now.Sub(st.updatedAt) > speedStale {
		s.mu.RUnlock()
		return 0, 0, 0, false
	}
	ttftMs = st.ttftMs
	tps = st.tps
	if reqBytes > 0 && st.upBps > 0 && float64(reqBytes) > st.avgBytes {
		extraBytes := float64(reqBytes) - st.avgBytes
		extraMs := (extraBytes / st.upBps) * 1000.0
		if extraMs >= uploadMinDelta {
			uploadMs = extraMs
		}
	}
	s.mu.RUnlock()
	return ttftMs, tps, uploadMs, ttftMs > 0
}

func (s *SpeedTracker) evictOldestLocked() {
	var oldestKey string
	var oldestTime time.Time
	for k, v := range s.entries {
		if oldestKey == "" || v.updatedAt.Before(oldestTime) {
			oldestKey = k
			oldestTime = v.updatedAt
		}
	}
	if oldestKey != "" {
		delete(s.entries, oldestKey)
	}
}
