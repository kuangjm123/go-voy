package aigw

import (
	"sync"
	"sync/atomic"

	"go-voy/pkg/routegroup"
)

// RuntimeSnapshot is an immutable, consistent view of AI Gateway configuration
// published by the coordinator.
type RuntimeSnapshot struct {
	Generation       uint64
	TeamMembers      map[string]*TeamMember
	VirtualKeys      map[string]*VirtualKey // indexed by key_id
	Pools            map[string]*ProviderPool
	Fallbacks        map[string]*FallbackPolicy
	RateLimits       map[string]*RateLimitPolicy
	Quotas           map[string]*QuotaPolicy
	RouteGroups      map[string]*routegroup.Group // indexed by xDS name ("rg/<id>" or "rg/<team>/<id>")
	ProviderClusters map[string]ProviderClusterInfo
}

// SnapshotStore holds the active RuntimeSnapshot behind an atomic pointer and
// broadcasts snapshot swaps for event-driven waiters (e.g. /v1/models long poll).
type SnapshotStore struct {
	current atomic.Pointer[RuntimeSnapshot]

	notifyMu sync.Mutex
	notifyCh chan struct{}
}

// NewSnapshotStore creates an empty SnapshotStore.
func NewSnapshotStore() *SnapshotStore {
	return &SnapshotStore{
		notifyCh: make(chan struct{}),
	}
}

// Get returns the current immutable RuntimeSnapshot, or nil if still warming.
func (s *SnapshotStore) Get() *RuntimeSnapshot {
	if s == nil {
		return nil
	}
	return s.current.Load()
}

// Changed returns a channel that is closed the next time Swap publishes a new
// snapshot. Callers must acquire this channel BEFORE reading Get() to avoid
// missing concurrent updates.
func (s *SnapshotStore) Changed() <-chan struct{} {
	if s == nil {
		return nil
	}
	s.notifyMu.Lock()
	if s.notifyCh == nil {
		s.notifyCh = make(chan struct{})
	}
	ch := s.notifyCh
	s.notifyMu.Unlock()
	return ch
}

// Swap atomically publishes a new RuntimeSnapshot and wakes any waiters.
func (s *SnapshotStore) Swap(next *RuntimeSnapshot) {
	if s == nil {
		return
	}
	s.current.Store(next)
	s.notifyMu.Lock()
	if s.notifyCh != nil {
		close(s.notifyCh)
	}
	s.notifyCh = make(chan struct{})
	s.notifyMu.Unlock()
}
