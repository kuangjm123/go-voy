package server

import (
	"context"
	"time"

	"google.golang.org/grpc"

	"go-voy/pkg/aigw"
	"go-voy/pkg/bundle"
	"go-voy/pkg/config"
	"go-voy/pkg/controlplane/pricing"
	"go-voy/pkg/guardrails"
	"go-voy/pkg/mcp"
	"go-voy/pkg/policy"
	"go-voy/pkg/report"
	rgruntime "go-voy/pkg/routegroup/runtime"
	"go-voy/pkg/secret"
	"go-voy/pkg/stats"
)

// GatewayRuntime holds process-wide AI Gateway state shared across all
// listeners and HTTP connection managers.
type GatewayRuntime struct {
	NodeID      string
	Secrets     *secret.Store
	Bundles     *bundle.Store
	Selector    *aigw.PoolSelector
	Adaptive    *aigw.AdaptiveTracker
	Supply      *aigw.SupplyController
	Overload    *aigw.NodeOverloadGuard
	Cooldown    *aigw.CooldownTracker
	Policy     policy.Engine
	Usage      report.UsageReporter
	Billing    report.BillingReporter
	Metrics    *aigw.Metrics
	Security   *aigw.SecurityPolicy
	Guardrails  *guardrails.Chain
	Cache       *aigw.ResponseCache
	MCP         *mcp.Gateway
	Pricing     *pricing.Engine
	RouteEngine *rgruntime.Engine
}

func buildSecurityPolicy(cfg *config.SecurityConfig) *aigw.SecurityPolicy {
	if cfg == nil {
		return nil
	}
	requireAuth := false
	if cfg.RequireAuth != nil {
		requireAuth = *cfg.RequireAuth
	}
	return &aigw.SecurityPolicy{
		BaseURL: aigw.BaseURLPolicy{
			AllowedDomains:  append([]string(nil), cfg.AllowedProviderDomains...),
			BlockPrivateIPs: cfg.BlockPrivateIPs,
		},
		RequireAuth:         requireAuth,
		MaxJSONDepth:        cfg.MaxJSONDepth,
		MaxModelLength:      cfg.MaxModelLength,
		MaxFallbackAttempts: cfg.MaxFallbackAttempts,
		MaxRetryAfter:       cfg.MaxRetryAfter.Std(),
	}
}

func newGatewayRuntime(cfg *config.Bootstrap, registry *stats.Registry, reportDialOpts []grpc.DialOption) (*GatewayRuntime, error) {
	var redisCfg *config.RedisConfig
	var polOpts policy.EngineOptions
	var usageCfg, billingCfg *config.ReportChannelConfig
	if cfg != nil && cfg.AIGateway != nil {
		if cfg.AIGateway.PolicyStore != nil {
			redisCfg = cfg.AIGateway.PolicyStore.Redis
			polOpts.ActiveNodes = cfg.AIGateway.PolicyStore.ActiveNodes
		}
		if cfg.AIGateway.Reporting != nil {
			usageCfg = cfg.AIGateway.Reporting.Usage
			billingCfg = cfg.AIGateway.Reporting.Billing
		}
	}

	var (
		nodeID   string
		security *aigw.SecurityPolicy
	)
	if cfg != nil {
		nodeID = cfg.Node.ID
		if cfg.AIGateway != nil {
			security = buildSecurityPolicy(cfg.AIGateway.Security)
		}
	}

	polEngine, err := policy.NewEngineWithOptions(redisCfg, registry, polOpts)
	if err != nil {
		return nil, err
	}

	usageRep, err := report.NewUsageReporter(usageCfg, nodeID, registry, reportDialOpts...)
	if err != nil {
		_ = polEngine.Close()
		return nil, err
	}

	billingRep, err := report.NewBillingReporter(billingCfg, nodeID, registry, reportDialOpts...)
	if err != nil {
		_ = usageRep.Close(context.Background())
		_ = polEngine.Close()
		return nil, err
	}

	selector := aigw.NewPoolSelector()
	adaptive := aigw.NewAdaptiveTracker(0.2)
	selector.SetAdaptiveTracker(adaptive)
	supply := aigw.NewSupplyController(aigw.SupplyConfig{
		ActiveNodes: polOpts.ActiveNodes,
	}, adaptive)
	overload := aigw.NewNodeOverloadGuard(aigw.NodeOverloadConfig{})

	cooldown := aigw.NewCooldownTracker()
	if dist := polEngine.DistributedCooldownStore(); dist != nil {
		cooldown.SetDistributedStore(dist)
	}

	pricingEngine := pricing.NewEngine(nil)
	routeEngine := rgruntime.NewEngine(rgruntime.Options{
		Pricing: pricingEngine,
		KV:      polEngine.SharedRoutingKV(),
	})

	return &GatewayRuntime{
		NodeID:      nodeID,
		Secrets:     secret.NewStore(),
		Bundles:     bundle.NewStore(),
		Selector:    selector,
		Adaptive:    adaptive,
		Supply:      supply,
		Overload:    overload,
		Cooldown:    cooldown,
		Policy:      polEngine,
		Usage:       usageRep,
		Billing:     billingRep,
		Metrics:     aigw.NewMetrics(registry),
		Security:    security,
		Pricing:     pricingEngine,
		RouteEngine: routeEngine,
	}, nil
}

func (r *GatewayRuntime) ReportingStatus() map[string]report.ChannelStatus {
	if r == nil {
		return nil
	}
	return map[string]report.ChannelStatus{
		"usage":   r.Usage.Status(),
		"billing": r.Billing.Status(),
	}
}

// ReceiptTTL returns the effective Redis RESERVED receipt TTL, or 0 if Redis
// policy enforcement is not configured.
func (r *GatewayRuntime) ReceiptTTL() time.Duration {
	if r == nil || r.Policy == nil {
		return 0
	}
	if p, ok := r.Policy.(interface{ ReceiptTTL() time.Duration }); ok {
		return p.ReceiptTTL()
	}
	return 0
}

func (r *GatewayRuntime) Close(ctx context.Context) error {
	if r == nil {
		return nil
	}
	var firstErr error
	if r.Billing != nil {
		if err := r.Billing.Close(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if r.Usage != nil {
		if err := r.Usage.Close(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if r.Policy != nil {
		if err := r.Policy.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
