package aigw

import "sync/atomic"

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
	ProviderClusters map[string]ProviderClusterInfo
}

// SnapshotStore holds the active RuntimeSnapshot behind an atomic pointer.
type SnapshotStore struct {
	current atomic.Pointer[RuntimeSnapshot]
}

// NewSnapshotStore creates an empty SnapshotStore.
func NewSnapshotStore() *SnapshotStore {
	return &SnapshotStore{}
}

// Get returns the current immutable RuntimeSnapshot, or nil if still warming.
func (s *SnapshotStore) Get() *RuntimeSnapshot {
	if s == nil {
		return nil
	}
	return s.current.Load()
}

// Swap atomically publishes a new RuntimeSnapshot.
func (s *SnapshotStore) Swap(next *RuntimeSnapshot) {
	if s == nil {
		return
	}
	s.current.Store(next)
}
