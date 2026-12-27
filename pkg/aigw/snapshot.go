package aigw

import (
	"sync"

	"go-voy/pkg/routegroup"
)

// RuntimeSnapshot is a read-only view of AI Gateway configuration.
// Entries stored inside maps are immutable pointers once created.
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

// StoreTx provides O(1) in-place mutations inside a single SnapshotStore WLock.
type StoreTx struct {
	s *SnapshotStore
}

func (tx *StoreTx) UpsertTeamMember(name string, tm *TeamMember) { tx.s.teamMembers[name] = tm }
func (tx *StoreTx) DeleteTeamMember(name string)                 { delete(tx.s.teamMembers, name) }

func (tx *StoreTx) UpsertVirtualKey(keyID string, vk *VirtualKey) { tx.s.virtualKeys[keyID] = vk }
func (tx *StoreTx) DeleteVirtualKey(keyID string)                 { delete(tx.s.virtualKeys, keyID) }

func (tx *StoreTx) UpsertPool(name string, p *ProviderPool) { tx.s.pools[name] = p }
func (tx *StoreTx) DeletePool(name string)                  { delete(tx.s.pools, name) }

func (tx *StoreTx) UpsertFallback(name string, fb *FallbackPolicy) { tx.s.fallbacks[name] = fb }
func (tx *StoreTx) DeleteFallback(name string)                     { delete(tx.s.fallbacks, name) }

func (tx *StoreTx) UpsertRateLimit(name string, rl *RateLimitPolicy) { tx.s.rateLimits[name] = rl }
func (tx *StoreTx) DeleteRateLimit(name string)                      { delete(tx.s.rateLimits, name) }

func (tx *StoreTx) UpsertQuota(name string, q *QuotaPolicy) { tx.s.quotas[name] = q }
func (tx *StoreTx) DeleteQuota(name string)                 { delete(tx.s.quotas, name) }

func (tx *StoreTx) UpsertRouteGroup(name string, g *routegroup.Group) { tx.s.routeGroups[name] = g }
func (tx *StoreTx) DeleteRouteGroup(name string)                      { delete(tx.s.routeGroups, name) }

func (tx *StoreTx) UpsertProviderCluster(name string, info ProviderClusterInfo) {
	tx.s.providerClusters[name] = info
}
func (tx *StoreTx) DeleteProviderCluster(name string) { delete(tx.s.providerClusters, name) }

// SnapshotStore holds active AI Gateway configuration behind a sync.RWMutex
// for O(1) incremental Delta updates without full-map cloning, while exposing
// zero-copy short-RLock View() access on the request hot path.
type SnapshotStore struct {
	mu               sync.RWMutex
	generation       uint64
	ready            bool
	teamMembers      map[string]*TeamMember
	virtualKeys      map[string]*VirtualKey
	pools            map[string]*ProviderPool
	fallbacks        map[string]*FallbackPolicy
	rateLimits       map[string]*RateLimitPolicy
	quotas           map[string]*QuotaPolicy
	routeGroups      map[string]*routegroup.Group
	providerClusters map[string]ProviderClusterInfo

	notifyMu sync.Mutex
	notifyCh chan struct{}
}

// NewSnapshotStore creates an empty SnapshotStore.
func NewSnapshotStore() *SnapshotStore {
	return &SnapshotStore{
		teamMembers:      make(map[string]*TeamMember),
		virtualKeys:      make(map[string]*VirtualKey),
		pools:            make(map[string]*ProviderPool),
		fallbacks:        make(map[string]*FallbackPolicy),
		rateLimits:       make(map[string]*RateLimitPolicy),
		quotas:           make(map[string]*QuotaPolicy),
		routeGroups:      make(map[string]*routegroup.Group),
		providerClusters: make(map[string]ProviderClusterInfo),
		notifyCh:         make(chan struct{}),
	}
}

func (s *SnapshotStore) ensureMapsLocked() {
	if s.teamMembers == nil {
		s.teamMembers = make(map[string]*TeamMember)
	}
	if s.virtualKeys == nil {
		s.virtualKeys = make(map[string]*VirtualKey)
	}
	if s.pools == nil {
		s.pools = make(map[string]*ProviderPool)
	}
	if s.fallbacks == nil {
		s.fallbacks = make(map[string]*FallbackPolicy)
	}
	if s.rateLimits == nil {
		s.rateLimits = make(map[string]*RateLimitPolicy)
	}
	if s.quotas == nil {
		s.quotas = make(map[string]*QuotaPolicy)
	}
	if s.routeGroups == nil {
		s.routeGroups = make(map[string]*routegroup.Group)
	}
	if s.providerClusters == nil {
		s.providerClusters = make(map[string]ProviderClusterInfo)
	}
}

func (s *SnapshotStore) broadcastChanged() {
	s.notifyMu.Lock()
	if s.notifyCh != nil {
		close(s.notifyCh)
	}
	s.notifyCh = make(chan struct{})
	s.notifyMu.Unlock()
}

// ApplyBatch executes O(1) incremental updates under a single write lock,
// bumps generation, marks the store ready, and wakes Changed() waiters.
func (s *SnapshotStore) ApplyBatch(fn func(tx *StoreTx)) uint64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	s.ensureMapsLocked()
	if fn != nil {
		fn(&StoreTx{s: s})
	}
	s.generation++
	s.ready = true
	gen := s.generation
	s.mu.Unlock()

	s.broadcastChanged()
	return gen
}

// View executes fn while holding a short read lock, exposing a zero-copy
// read-only RuntimeSnapshot view. Callers MUST NOT retain map references
// returned inside snap beyond fn's execution; immutable entry pointers
// (*VirtualKey, *ProviderPool, etc.) may be retained safely.
// Returns false if no configuration has been published yet.
func (s *SnapshotStore) View(fn func(snap *RuntimeSnapshot)) bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	if !s.ready {
		s.mu.RUnlock()
		return false
	}
	view := RuntimeSnapshot{
		Generation:       s.generation,
		TeamMembers:      s.teamMembers,
		VirtualKeys:      s.virtualKeys,
		Pools:            s.pools,
		Fallbacks:        s.fallbacks,
		RateLimits:       s.rateLimits,
		Quotas:           s.quotas,
		RouteGroups:      s.routeGroups,
		ProviderClusters: s.providerClusters,
	}
	fn(&view)
	s.mu.RUnlock()
	return true
}

// GetPool returns an immutable *ProviderPool pointer under a short read lock.
func (s *SnapshotStore) GetPool(name string) (*ProviderPool, bool) {
	if s == nil {
		return nil, false
	}
	s.mu.RLock()
	p, ok := s.pools[name]
	s.mu.RUnlock()
	return p, ok
}

// Generation returns the current active generation.
func (s *SnapshotStore) Generation() uint64 {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	gen := s.generation
	s.mu.RUnlock()
	return gen
}

// Get returns a shallow-cloned immutable RuntimeSnapshot (safe to read outside
// the lock) or nil if still warming. Hot-path callers should prefer View().
func (s *SnapshotStore) Get() *RuntimeSnapshot {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.ready {
		return nil
	}
	return &RuntimeSnapshot{
		Generation:       s.generation,
		TeamMembers:      cloneMap(s.teamMembers),
		VirtualKeys:      cloneMap(s.virtualKeys),
		Pools:            cloneMap(s.pools),
		Fallbacks:        cloneMap(s.fallbacks),
		RateLimits:       cloneMap(s.rateLimits),
		Quotas:           cloneMap(s.quotas),
		RouteGroups:      cloneMap(s.routeGroups),
		ProviderClusters: cloneMap(s.providerClusters),
	}
}

// Changed returns a channel that is closed the next time ApplyBatch or Swap
// publishes an update.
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

// Swap atomically replaces the entire store contents (retained for tests and
// static bootstrap callers).
func (s *SnapshotStore) Swap(next *RuntimeSnapshot) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if next == nil {
		s.ready = false
		s.teamMembers = make(map[string]*TeamMember)
		s.virtualKeys = make(map[string]*VirtualKey)
		s.pools = make(map[string]*ProviderPool)
		s.fallbacks = make(map[string]*FallbackPolicy)
		s.rateLimits = make(map[string]*RateLimitPolicy)
		s.quotas = make(map[string]*QuotaPolicy)
		s.routeGroups = make(map[string]*routegroup.Group)
		s.providerClusters = make(map[string]ProviderClusterInfo)
	} else {
		if next.Generation > 0 {
			s.generation = next.Generation
		} else {
			s.generation++
		}
		s.ready = true
		s.teamMembers = cloneMap(next.TeamMembers)
		s.virtualKeys = cloneMap(next.VirtualKeys)
		s.pools = cloneMap(next.Pools)
		s.fallbacks = cloneMap(next.Fallbacks)
		s.rateLimits = cloneMap(next.RateLimits)
		s.quotas = cloneMap(next.Quotas)
		s.routeGroups = cloneMap(next.RouteGroups)
		s.providerClusters = cloneMap(next.ProviderClusters)
	}
	s.mu.Unlock()

	s.broadcastChanged()
}

func cloneMap[K comparable, V any](src map[K]V) map[K]V {
	dst := make(map[K]V, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}
