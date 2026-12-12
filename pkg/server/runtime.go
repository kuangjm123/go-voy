package server

import (
	"go-voy/pkg/aigw"
	"go-voy/pkg/config"
	"go-voy/pkg/policy"
	"go-voy/pkg/secret"
	"go-voy/pkg/stats"
)

// GatewayRuntime holds process-wide AI Gateway state shared across all
// listeners and HTTP connection managers.
type GatewayRuntime struct {
	Secrets   *secret.Store
	Snapshots *aigw.SnapshotStore
	Selector  *aigw.PoolSelector
	Cooldown  *aigw.CooldownTracker
	Policy    policy.Engine
	Metrics   *aigw.Metrics
}

func newGatewayRuntime(cfg *config.Bootstrap, registry *stats.Registry) (*GatewayRuntime, error) {
	var redisCfg *config.RedisConfig
	if cfg != nil && cfg.AIGateway != nil && cfg.AIGateway.PolicyStore != nil {
		redisCfg = cfg.AIGateway.PolicyStore.Redis
	}
	polEngine, err := policy.NewEngine(redisCfg, registry)
	if err != nil {
		return nil, err
	}
	return &GatewayRuntime{
		Secrets:   secret.NewStore(),
		Snapshots: aigw.NewSnapshotStore(),
		Selector:  aigw.NewPoolSelector(),
		Cooldown:  aigw.NewCooldownTracker(),
		Policy:    polEngine,
		Metrics:   aigw.NewMetrics(registry),
	}, nil
}

func (r *GatewayRuntime) Close() error {
	if r == nil || r.Policy == nil {
		return nil
	}
	return r.Policy.Close()
}
