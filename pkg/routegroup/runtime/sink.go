package runtime

import (
	"sync"
	"time"
)

const sinkTTL = 30 * time.Minute

type sinkEntry struct {
	at  time.Time
	seq uint64
}

// SinkTracker tracks candidates that hit 429 rate limits despite having remaining quota
// and stably demotes them to the tail in order of occurrence (sunk sequence).
type SinkTracker struct {
	mu  sync.RWMutex
	seq uint64
	m   map[string]sinkEntry
	now func() time.Time
}

// NewSinkTracker creates a SinkTracker.
func NewSinkTracker() *SinkTracker {
	return &SinkTracker{
		m:   make(map[string]sinkEntry),
		now: time.Now,
	}
}

// Sink marks key with a monotonically increasing sequence so sinkPlanned pushes it behind newer/unsunk seats.
func (s *SinkTracker) Sink(key string) uint64 {
	if s == nil || key == "" {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	s.m[key] = sinkEntry{at: s.now(), seq: s.seq}
	return s.seq
}

// Clear removes a key from the sunk table (e.g., on explicit recovery or reset).
func (s *SinkTracker) Clear(key string) {
	if s == nil || key == "" {
		return
	}
	s.mu.Lock()
	delete(s.m, key)
	s.mu.Unlock()
}

// Seq returns the active sink sequence for key (0 if unsunk or expired).
func (s *SinkTracker) Seq(key string) uint64 {
	if s == nil || key == "" {
		return 0
	}
	now := s.now()
	s.mu.RLock()
	e, ok := s.m[key]
	s.mu.RUnlock()
	if !ok {
		return 0
	}
	if now.Sub(e.at) > sinkTTL {
		s.mu.Lock()
		if cur, still := s.m[key]; still && s.now().Sub(cur.at) > sinkTTL {
			delete(s.m, key)
		}
		s.mu.Unlock()
		return 0
	}
	return e.seq
}
