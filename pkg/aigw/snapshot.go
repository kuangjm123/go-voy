package aigw

import (
	"go-voy/pkg/cowmap"
	"go-voy/pkg/routegroup"
)

const (
	cowBucketsLarge  = 64 // VirtualKeys
	cowBucketsMedium = 16 // TeamMembers, Pools, RouteGroups, ProviderClusters
	cowBucketsSmall  = 8  // Fallbacks, RateLimits, Quotas
)

// RuntimeSnapshot is an immutable, lock-free view of AI Gateway configuration
// backed by sharded COWMaps. Incremental Delta updates structurally share all
// unmodified tables and unmodified buckets without full-map cloning.
type RuntimeSnapshot struct {
	Generation       uint64
	Teams            *cowmap.Map[*Team]
	TeamMembers      *cowmap.Map[*TeamMember]
	VirtualKeys      *cowmap.Map[*VirtualKey] // indexed by key_id
	Pools            *cowmap.Map[*ProviderPool]
	Fallbacks        *cowmap.Map[*FallbackPolicy]
	RateLimits       *cowmap.Map[*RateLimitPolicy]
	Quotas           *cowmap.Map[*QuotaPolicy]
	RouteGroups      *cowmap.Map[*routegroup.Group] // indexed by xDS name ("rg/<id>" or "rg/<team>/<id>")
	ProviderClusters *cowmap.Map[ProviderClusterInfo]
	PricingCatalog   *PricingCatalog
	PricingResolver  *RuntimePricing
}

// NewEmptySnapshot creates an empty immutable RuntimeSnapshot at generation gen.
func NewEmptySnapshot(gen uint64) *RuntimeSnapshot {
	return &RuntimeSnapshot{
		Generation:       gen,
		Teams:            cowmap.New[*Team](cowBucketsMedium),
		TeamMembers:      cowmap.New[*TeamMember](cowBucketsMedium),
		VirtualKeys:      cowmap.New[*VirtualKey](cowBucketsLarge),
		Pools:            cowmap.New[*ProviderPool](cowBucketsMedium),
		Fallbacks:        cowmap.New[*FallbackPolicy](cowBucketsSmall),
		RateLimits:       cowmap.New[*RateLimitPolicy](cowBucketsSmall),
		Quotas:           cowmap.New[*QuotaPolicy](cowBucketsSmall),
		RouteGroups:      cowmap.New[*routegroup.Group](cowBucketsMedium),
		ProviderClusters: cowmap.New[ProviderClusterInfo](cowBucketsMedium),
	}
}

// StoreTx collects incremental mutations for a single sharded-COW batch update.
type StoreTx struct {
	teamUpserts   map[string]*Team
	teamDeletes   []string
	tmUpserts     map[string]*TeamMember
	tmDeletes     []string
	vkUpserts     map[string]*VirtualKey
	vkDeletes     []string
	poolUpserts   map[string]*ProviderPool
	poolDeletes   []string
	fbUpserts     map[string]*FallbackPolicy
	fbDeletes     []string
	rlUpserts     map[string]*RateLimitPolicy
	rlDeletes     []string
	qUpserts      map[string]*QuotaPolicy
	qDeletes      []string
	rgUpserts     map[string]*routegroup.Group
	rgDeletes     []string
	pcUpserts     map[string]ProviderClusterInfo
	pcDeletes     []string
	pricingSet    bool
	pricingVal    *PricingCatalog
	pricingEngine *RuntimePricing
}

func (tx *StoreTx) UpsertTeam(teamID string, t *Team) {
	if tx.teamUpserts == nil {
		tx.teamUpserts = make(map[string]*Team)
	}
	tx.teamUpserts[teamID] = t
}
func (tx *StoreTx) DeleteTeam(teamID string) { tx.teamDeletes = append(tx.teamDeletes, teamID) }

func (tx *StoreTx) SetPricingCatalog(cat *PricingCatalog, resolver *RuntimePricing) {
	tx.pricingSet = true
	tx.pricingVal = cat
	tx.pricingEngine = resolver
}

func (tx *StoreTx) UpsertTeamMember(name string, tm *TeamMember) {
	if tx.tmUpserts == nil {
		tx.tmUpserts = make(map[string]*TeamMember)
	}
	tx.tmUpserts[name] = tm
}
func (tx *StoreTx) DeleteTeamMember(name string) { tx.tmDeletes = append(tx.tmDeletes, name) }

func (tx *StoreTx) UpsertVirtualKey(keyID string, vk *VirtualKey) {
	if tx.vkUpserts == nil {
		tx.vkUpserts = make(map[string]*VirtualKey)
	}
	tx.vkUpserts[keyID] = vk
}
func (tx *StoreTx) DeleteVirtualKey(keyID string) { tx.vkDeletes = append(tx.vkDeletes, keyID) }

func (tx *StoreTx) UpsertPool(name string, p *ProviderPool) {
	if tx.poolUpserts == nil {
		tx.poolUpserts = make(map[string]*ProviderPool)
	}
	tx.poolUpserts[name] = p
}
func (tx *StoreTx) DeletePool(name string) { tx.poolDeletes = append(tx.poolDeletes, name) }

func (tx *StoreTx) UpsertFallback(name string, fb *FallbackPolicy) {
	if tx.fbUpserts == nil {
		tx.fbUpserts = make(map[string]*FallbackPolicy)
	}
	tx.fbUpserts[name] = fb
}
func (tx *StoreTx) DeleteFallback(name string) { tx.fbDeletes = append(tx.fbDeletes, name) }

func (tx *StoreTx) UpsertRateLimit(name string, rl *RateLimitPolicy) {
	if tx.rlUpserts == nil {
		tx.rlUpserts = make(map[string]*RateLimitPolicy)
	}
	tx.rlUpserts[name] = rl
}
func (tx *StoreTx) DeleteRateLimit(name string) { tx.rlDeletes = append(tx.rlDeletes, name) }

func (tx *StoreTx) UpsertQuota(name string, q *QuotaPolicy) {
	if tx.qUpserts == nil {
		tx.qUpserts = make(map[string]*QuotaPolicy)
	}
	tx.qUpserts[name] = q
}
func (tx *StoreTx) DeleteQuota(name string) { tx.qDeletes = append(tx.qDeletes, name) }

func (tx *StoreTx) UpsertRouteGroup(name string, g *routegroup.Group) {
	if tx.rgUpserts == nil {
		tx.rgUpserts = make(map[string]*routegroup.Group)
	}
	tx.rgUpserts[name] = g
}
func (tx *StoreTx) DeleteRouteGroup(name string) { tx.rgDeletes = append(tx.rgDeletes, name) }

func (tx *StoreTx) UpsertProviderCluster(name string, info ProviderClusterInfo) {
	if tx.pcUpserts == nil {
		tx.pcUpserts = make(map[string]ProviderClusterInfo)
	}
	tx.pcUpserts[name] = info
}
func (tx *StoreTx) DeleteProviderCluster(name string) { tx.pcDeletes = append(tx.pcDeletes, name) }

// ApplyTo produces a new immutable RuntimeSnapshot sharing all unmodified
// sub-tables and unmodified buckets from base.
func (tx *StoreTx) ApplyTo(base *RuntimeSnapshot, nextGen uint64) *RuntimeSnapshot {
	if base == nil {
		base = NewEmptySnapshot(0)
	}
	pricingCat := base.PricingCatalog
	pricingRes := base.PricingResolver
	if tx.pricingSet {
		pricingCat = tx.pricingVal
		pricingRes = tx.pricingEngine
	}
	return &RuntimeSnapshot{
		Generation:       nextGen,
		Teams:            applyCOW(base.Teams, tx.teamUpserts, tx.teamDeletes, cowBucketsMedium),
		TeamMembers:      applyCOW(base.TeamMembers, tx.tmUpserts, tx.tmDeletes, cowBucketsMedium),
		VirtualKeys:      applyCOW(base.VirtualKeys, tx.vkUpserts, tx.vkDeletes, cowBucketsLarge),
		Pools:            applyCOW(base.Pools, tx.poolUpserts, tx.poolDeletes, cowBucketsMedium),
		Fallbacks:        applyCOW(base.Fallbacks, tx.fbUpserts, tx.fbDeletes, cowBucketsSmall),
		RateLimits:       applyCOW(base.RateLimits, tx.rlUpserts, tx.rlDeletes, cowBucketsSmall),
		Quotas:           applyCOW(base.Quotas, tx.qUpserts, tx.qDeletes, cowBucketsSmall),
		RouteGroups:      applyCOW(base.RouteGroups, tx.rgUpserts, tx.rgDeletes, cowBucketsMedium),
		ProviderClusters: applyCOW(base.ProviderClusters, tx.pcUpserts, tx.pcDeletes, cowBucketsMedium),
		PricingCatalog:   pricingCat,
		PricingResolver:  pricingRes,
	}
}

func applyCOW[V any](cur *cowmap.Map[V], upserts map[string]V, deletes []string, buckets int) *cowmap.Map[V] {
	if cur == nil {
		cur = cowmap.New[V](buckets)
	}
	return cur.Apply(upserts, deletes)
}
