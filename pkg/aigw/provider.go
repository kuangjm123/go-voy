package aigw

import (
	"math/rand/v2"
	"sort"
	"sync"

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

// PoolSelector orders enabled, model-compatible, non-cooling targets for a pool
// using Smooth Weighted Round-Robin (SWRR) or Weighted Random selection.
type PoolSelector struct {
	mu       sync.RWMutex
	swrr     map[string]*swrrState
	adaptive *AdaptiveTracker
}

// SetAdaptiveTracker attaches an EWMA AdaptiveTracker used by SelectionAdaptiveEWMA pools.
func (s *PoolSelector) SetAdaptiveTracker(t *AdaptiveTracker) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.adaptive = t
	s.mu.Unlock()
}

type swrrState struct {
	mu      sync.Mutex
	current map[string]int64
}

// NewPoolSelector creates a PoolSelector.
func NewPoolSelector() *PoolSelector {
	return &PoolSelector{
		swrr: make(map[string]*swrrState),
	}
}

func (s *PoolSelector) stateFor(poolName string) *swrrState {
	s.mu.RLock()
	st, ok := s.swrr[poolName]
	s.mu.RUnlock()
	if ok {
		return st
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if st, ok = s.swrr[poolName]; ok {
		return st
	}
	st = &swrrState{current: make(map[string]int64)}
	s.swrr[poolName] = st
	return st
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
		info, ok := snap.ProviderClusters.Get(t.Cluster)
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
		if len(cooling) == 0 {
			return nil
		}
		return s.orderWeighted(pool.Name, pool.Selection, requestedModel, cooling)
	}
	return s.orderWeighted(pool.Name, pool.Selection, requestedModel, active)
}

func (s *PoolSelector) orderWeighted(poolName string, policy TargetSelectionPolicy, requestedModel string, targets []ProviderTarget) []ProviderTarget {
	if len(targets) <= 1 {
		return append([]ProviderTarget(nil), targets...)
	}
	if policy == SelectionAdaptiveEWMA {
		s.mu.RLock()
		tracker := s.adaptive
		s.mu.RUnlock()
		if tracker != nil {
			type scored struct {
				target ProviderTarget
				score  float64
				idx    int
			}
			items := make([]scored, len(targets))
			for i, t := range targets {
				sc, _ := tracker.Score(poolName, t.Name, requestedModel)
				items[i] = scored{target: t, score: sc, idx: i}
			}
			sort.SliceStable(items, func(i, j int) bool {
				if items[i].score != items[j].score {
					return items[i].score < items[j].score
				}
				if items[i].target.Weight != items[j].target.Weight {
					return items[i].target.Weight > items[j].target.Weight
				}
				return items[i].idx < items[j].idx
			})
			out := make([]ProviderTarget, len(items))
			for i, it := range items {
				out[i] = it.target
			}
			return out
		}
	}
	firstIdx := 0
	if policy == SelectionWeightedRandom {
		totalWeight := uint64(0)
		for _, t := range targets {
			w := uint64(t.Weight)
			if w == 0 {
				w = 1
			}
			totalWeight += w
		}
		pick := rand.Uint64N(totalWeight)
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
	} else {
		// Smooth Weighted Round-Robin (Nginx algorithm) avoids sending
		// contiguous bursts to the highest-weighted target.
		st := s.stateFor(poolName)
		st.mu.Lock()
		var totalWeight int64
		bestIdx := 0
		var bestCur int64
		for i, t := range targets {
			w := int64(t.Weight)
			if w <= 0 {
				w = 1
			}
			totalWeight += w
			cur := st.current[t.Name] + w
			st.current[t.Name] = cur
			if i == 0 || cur > bestCur {
				bestCur = cur
				bestIdx = i
			}
		}
		st.current[targets[bestIdx].Name] -= totalWeight
		st.mu.Unlock()
		firstIdx = bestIdx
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
