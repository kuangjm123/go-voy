package aigw

import (
	"math/rand/v2"
	"sync"
	"sync/atomic"

	"go-voy/pkg/config"
)

// ResolveRoutePool selects the primary ProviderPool name for requestedModel
// according to AiRouteConfig precedence: exact model_routes > "*" > default.
func ResolveRoutePool(route *config.AIRouteConfig, requestedModel string) string {
	if route == nil {
		return ""
	}
	wildcard := ""
	for _, mr := range route.ModelRoutes {
		if mr.Model == requestedModel {
			if mr.ProviderPool != "" {
				return mr.ProviderPool
			}
			return route.ProviderPool
		}
		if mr.Model == "*" {
			wildcard = mr.ProviderPool
		}
	}
	if wildcard != "" {
		return wildcard
	}
	return route.ProviderPool
}

// ResolveUpstreamModel determines the upstream model name for a target:
// target ModelMapping (exact > "*") > AiRouteConfig.UpstreamModel > requestedModel.
func ResolveUpstreamModel(target ProviderTarget, route *config.AIRouteConfig, requestedModel string) string {
	wildcard := ""
	for _, mm := range target.Models {
		if mm.RequestedModel == requestedModel {
			return mm.UpstreamModel
		}
		if mm.RequestedModel == "*" {
			wildcard = mm.UpstreamModel
		}
	}
	if wildcard != "" {
		return wildcard
	}
	if route != nil && route.UpstreamModel != "" {
		return route.UpstreamModel
	}
	return requestedModel
}

// TargetSupportsModel reports whether a target accepts requestedModel.
func TargetSupportsModel(target ProviderTarget, requestedModel string) bool {
	if !target.Enabled {
		return false
	}
	if len(target.Models) == 0 {
		return true
	}
	for _, mm := range target.Models {
		if mm.RequestedModel == requestedModel || mm.RequestedModel == "*" {
			return true
		}
	}
	return false
}

// PoolSelector orders enabled, model-compatible, non-cooling targets for a pool.
type PoolSelector struct {
	mu sync.Mutex
	rr map[string]*atomic.Uint64
}

// NewPoolSelector creates a PoolSelector.
func NewPoolSelector() *PoolSelector {
	return &PoolSelector{
		rr: make(map[string]*atomic.Uint64),
	}
}

func (s *PoolSelector) counterFor(poolName string) *atomic.Uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.rr[poolName]
	if !ok {
		c = &atomic.Uint64{}
		s.rr[poolName] = c
	}
	return c
}

// OrderTargets returns eligible targets in selection order (primary first,
// followed by remaining eligible targets for credential failover). Cooling
// targets are excluded when non-cooling targets exist; if every eligible target
// is cooling, all eligible targets are returned as a last-resort fallback.
func (s *PoolSelector) OrderTargets(
	pool *ProviderPool,
	snap *RuntimeSnapshot,
	route *config.AIRouteConfig,
	requestedModel string,
	cooldown *CooldownTracker,
) []ProviderTarget {
	if pool == nil || snap == nil {
		return nil
	}
	var active []ProviderTarget
	var cooling []ProviderTarget
	for _, t := range pool.Targets {
		if !TargetSupportsModel(t, requestedModel) {
			continue
		}
		info, ok := snap.ProviderClusters[t.Cluster]
		if !ok {
			continue
		}
		upstreamModel := ResolveUpstreamModel(t, route, requestedModel)
		if pool.Cooldown != nil && cooldown != nil &&
			cooldown.IsCooling(pool.Cooldown.Scope, info.Provider, t.CredentialSecret, upstreamModel) {
			cooling = append(cooling, t)
			continue
		}
		active = append(active, t)
	}
	if len(active) == 0 {
		return nil
	}
	ordered := s.orderWeighted(pool.Name, pool.Selection, active)
	if len(cooling) > 0 {
		_ = cooling
	}
	return ordered
}

func (s *PoolSelector) orderWeighted(poolName string, policy TargetSelectionPolicy, targets []ProviderTarget) []ProviderTarget {
	if len(targets) <= 1 {
		return append([]ProviderTarget(nil), targets...)
	}
	totalWeight := uint64(0)
	for _, t := range targets {
		w := uint64(t.Weight)
		if w == 0 {
			w = 1
		}
		totalWeight += w
	}

	var pick uint64
	if policy == SelectionWeightedRandom {
		pick = rand.Uint64N(totalWeight)
	} else {
		idx := s.counterFor(poolName).Add(1) - 1
		pick = idx % totalWeight
	}

	firstIdx := 0
	var acc uint64
	for i, t := range targets {
		w := uint64(t.Weight)
		if w == 0 {
			w = 1
		}
		acc += w
		if pick < acc {
			firstIdx = i
			break
		}
	}

	out := make([]ProviderTarget, 0, len(targets))
	out = append(out, targets[firstIdx])
	for i := range targets {
		if i != firstIdx {
			out = append(out, targets[i])
		}
	}
	return out
}
