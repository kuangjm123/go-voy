package aigw

import (
	"fmt"
	"strings"

	"go-voy/pkg/config"
)

// BuildAttemptPlan constructs the ordered list of AttemptCandidates across the
// primary pool (credential failover) and FallbackPolicy target_refs (provider
// fallback), bounded by max_attempts.
func BuildAttemptPlan(
	snap *RuntimeSnapshot,
	selector *PoolSelector,
	cooldown *CooldownTracker,
	route *config.AIRouteConfig,
	requestedModel string,
	primaryPoolName string,
	fb *FallbackPolicy,
) ([]AttemptCandidate, error) {
	if snap == nil {
		return nil, fmt.Errorf("aigw: runtime snapshot is nil")
	}
	if selector == nil {
		selector = NewPoolSelector()
	}

	maxAttempts := 1
	if fb != nil && fb.MaxAttempts > 0 {
		maxAttempts = fb.MaxAttempts
	}

	type candKey struct {
		pool   string
		target string
	}
	seen := make(map[candKey]struct{})
	var plan []AttemptCandidate

	addTarget := func(poolName string, t ProviderTarget) {
		if len(plan) >= maxAttempts {
			return
		}
		key := candKey{pool: poolName, target: t.Name}
		if _, dup := seen[key]; dup {
			return
		}
		info, ok := snap.ProviderClusters.Get(t.Cluster)
		if !ok {
			return
		}
		seen[key] = struct{}{}
		plan = append(plan, AttemptCandidate{
			Pool:              poolName,
			Target:            t.Name,
			Cluster:           t.Cluster,
			Provider:          info.Provider,
			BaseURL:           info.BaseURL,
			APIStyle:          info.APIStyle,
			CredentialSecret:  t.CredentialSecret,
			UpstreamModel:     ResolveUpstreamModel(t, route, requestedModel),
			SupportsStreaming: info.SupportsStreaming,
			Supply:            t.Supply,
		})
	}

	if primaryPoolName != "" {
		if pool, ok := snap.Pools.Get(primaryPoolName); ok {
			for _, t := range selector.OrderTargets(pool, snap, route, requestedModel, cooldown) {
				addTarget(primaryPoolName, t)
			}
		}
	}

	if fb != nil {
		for _, ref := range fb.TargetRefs {
			if len(plan) >= maxAttempts {
				break
			}
			poolName, targetName := parseRef(ref)
			pool, ok := snap.Pools.Get(poolName)
			if !ok {
				continue
			}
			if targetName != "" {
				for _, t := range pool.Targets {
					if t.Name == targetName && TargetSupportsModel(t, requestedModel) {
						info, ok := snap.ProviderClusters.Get(t.Cluster)
						if !ok {
							continue
						}
						um := ResolveUpstreamModel(t, route, requestedModel)
						if pool.Cooldown != nil && cooldown != nil &&
							cooldown.IsCooling(pool.Cooldown.Scope, info.Provider, t.CredentialSecret, um) {
							continue
						}
						addTarget(poolName, t)
						break
					}
				}
				continue
			}
			for _, t := range selector.OrderTargets(pool, snap, route, requestedModel, cooldown) {
				addTarget(poolName, t)
			}
		}
	}

	if len(plan) == 0 {
		return nil, fmt.Errorf("no eligible provider target for model %q", requestedModel)
	}
	return plan, nil
}

func parseRef(ref string) (poolName, targetName string) {
	rest := strings.TrimPrefix(ref, "pool/")
	parts := strings.Split(rest, "/")
	if len(parts) == 3 && parts[1] == "target" {
		return "pool/" + parts[0], parts[2]
	}
	return ref, ""
}
