package agent

import (
	"fmt"
	"os"

	"gopkg.in/yaml.v3"

	"go-voy/pkg/config"
)

// BootstrapOptions configures dynamic bootstrap.yaml generation by govoy-agent.
type BootstrapOptions struct {
	BaseBootstrapPath string
	NodeID            string
	NodeCluster       string
	AdminAddress      string
	XDSProxyAddress   string
	RedisAddress      string
	UsageAddress      string
	UsageInsecure     bool
	BillingAddress    string
	BillingInsecure   bool
	HTTPPort          int
}

// RenderBootstrap loads BaseBootstrapPath (or builds a sensible default) and
// rewrites node, admin, and local xDS proxy settings.
func RenderBootstrap(opts BootstrapOptions) ([]byte, error) {
	var cfg *config.Bootstrap
	if opts.BaseBootstrapPath != "" {
		raw, err := os.ReadFile(opts.BaseBootstrapPath)
		if err != nil {
			return nil, fmt.Errorf("agent: read base bootstrap %q: %w", opts.BaseBootstrapPath, err)
		}
		cfg = &config.Bootstrap{}
		if err := yaml.Unmarshal(raw, cfg); err != nil {
			return nil, fmt.Errorf("agent: decode base bootstrap: %w", err)
		}
	} else {
		httpPort := opts.HTTPPort
		if httpPort <= 0 {
			httpPort = 10080
		}
		var typed yaml.Node
		_ = typed.Encode(map[string]any{
			"stat_prefix": "ai_ingress_http",
			"server_name": "go-voy",
			"rds": map[string]any{
				"route_config_name": "ai_routes",
				"ads":               true,
			},
			"http_filters": []map[string]any{
				{"name": "go_voy.filters.http.aigw"},
				{"name": "envoy.filters.http.router"},
			},
		})
		cfg = &config.Bootstrap{
			StaticResources: config.StaticResources{
				Listeners: []config.Listener{{
					Name:    "ai_ingress_http",
					Address: fmt.Sprintf("0.0.0.0:%d", httpPort),
					FilterChains: []config.FilterChain{{
						Name: "default",
						Filters: []config.FilterConfig{{
							Name:        "envoy.filters.network.http_connection_manager",
							TypedConfig: typed,
						}},
					}},
				}},
			},
		}
	}

	if opts.NodeID != "" {
		cfg.Node.ID = opts.NodeID
	}
	if opts.NodeCluster != "" {
		cfg.Node.Cluster = opts.NodeCluster
	}
	if opts.AdminAddress != "" {
		cfg.Admin.Address = opts.AdminAddress
	} else if cfg.Admin.Address == "" {
		cfg.Admin.Address = "127.0.0.1:9901"
	}

	if cfg.Istio.ADS == nil {
		cfg.Istio.ADS = &config.ADSConfig{}
	}
	// govoy connects to govoy-agent's local xDS Proxy over plaintext;
	// govoy-agent terminates mTLS and rotates SPIFFE certs transparently.
	cfg.Istio.ADS.Address = opts.XDSProxyAddress
	cfg.Istio.ADS.Insecure = true
	cfg.Istio.ADS.TLS = nil

	if opts.RedisAddress != "" {
		if cfg.AIGateway == nil {
			cfg.AIGateway = &config.AIGatewayConfig{}
		}
		if cfg.AIGateway.PolicyStore == nil {
			cfg.AIGateway.PolicyStore = &config.PolicyStoreConfig{}
		}
		if cfg.AIGateway.PolicyStore.Redis == nil {
			cfg.AIGateway.PolicyStore.Redis = &config.RedisConfig{}
		}
		cfg.AIGateway.PolicyStore.Redis.Address = opts.RedisAddress
	}
	if opts.UsageAddress != "" && cfg.AIGateway != nil && cfg.AIGateway.Reporting != nil && cfg.AIGateway.Reporting.Usage != nil {
		cfg.AIGateway.Reporting.Usage.GRPCAddress = opts.UsageAddress
		if opts.UsageInsecure {
			cfg.AIGateway.Reporting.Usage.Insecure = true
			cfg.AIGateway.Reporting.Usage.TLS = nil
		}
	}
	if opts.BillingAddress != "" && cfg.AIGateway != nil && cfg.AIGateway.Reporting != nil && cfg.AIGateway.Reporting.Billing != nil {
		cfg.AIGateway.Reporting.Billing.GRPCAddress = opts.BillingAddress
		if opts.BillingInsecure {
			cfg.AIGateway.Reporting.Billing.Insecure = true
			cfg.AIGateway.Reporting.Billing.TLS = nil
		}
	}

	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return yaml.Marshal(cfg)
}
