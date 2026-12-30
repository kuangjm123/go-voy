package aigw

import (
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// NodeOverloadConfig configures pure node-local self-protection (zero Redis dependency).
type NodeOverloadConfig struct {
	MaxInFlight    int64
	MaxHeapBytes   uint64
	MemSampleEvery time.Duration
}

// NodeOverloadGuard protects a single go-voy node against connection/in-flight
// storms and memory exhaustion, failing fast with 503 before auth or Redis.
type NodeOverloadGuard struct {
	maxInFlight  int64
	maxHeapBytes uint64
	sampleEvery  time.Duration

	inFlight    atomic.Int64
	memMu       sync.Mutex
	lastSample  time.Time
	cachedHeap  uint64
	heapReader  func() uint64 // injectable for deterministic unit tests
}

// NewNodeOverloadGuard constructs a pure local overload guard.
func NewNodeOverloadGuard(cfg NodeOverloadConfig) *NodeOverloadGuard {
	every := cfg.MemSampleEvery
	if every <= 0 {
		every = 250 * time.Millisecond
	}
	return &NodeOverloadGuard{
		maxInFlight:  cfg.MaxInFlight,
		maxHeapBytes: cfg.MaxHeapBytes,
		sampleEvery:  every,
		heapReader: func() uint64 {
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			return ms.HeapAlloc
		},
	}
}

// TryAdmit checks memory watermark and in-flight limit. When admitted, the
// returned release function MUST be called exactly once when the request ends.
func (g *NodeOverloadGuard) TryAdmit() (release func(), ok bool, reason string) {
	if g == nil {
		return func() {}, true, ""
	}
	if g.maxHeapBytes > 0 {
		if g.currentHeapBytes() >= g.maxHeapBytes {
			return nil, false, "memory_watermark"
		}
	}
	if g.maxInFlight > 0 {
		cur := g.inFlight.Add(1)
		if cur > g.maxInFlight {
			g.inFlight.Add(-1)
			return nil, false, "max_inflight"
		}
		var once sync.Once
		return func() {
			once.Do(func() { g.inFlight.Add(-1) })
		}, true, ""
	}
	return func() {}, true, ""
}

// InFlight returns the current local in-flight request count.
func (g *NodeOverloadGuard) InFlight() int64 {
	if g == nil {
		return 0
	}
	return g.inFlight.Load()
}

func (g *NodeOverloadGuard) currentHeapBytes() uint64 {
	now := time.Now()
	g.memMu.Lock()
	defer g.memMu.Unlock()
	if !g.lastSample.IsZero() && now.Sub(g.lastSample) < g.sampleEvery {
		return g.cachedHeap
	}
	g.cachedHeap = g.heapReader()
	g.lastSample = now
	return g.cachedHeap
}
