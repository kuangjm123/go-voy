package agent

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"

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
	ReportingBackend  string   // "" | "grpc" | "kafka"
	KafkaBrokers      []string // optional override when ReportingBackend == "kafka"
	KafkaUsageTopic   string
	KafkaBillingTopic string
	HTTPPort          int
	HTTPSPort         int
	EnableLDS         bool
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
	if opts.EnableLDS {
		cfg.StaticResources.Listeners = nil
		if cfg.Istio.ADS == nil {
			cfg.Istio.ADS = &config.ADSConfig{}
		}
		cfg.Istio.ADS.EnableLDS = true
	} else if opts.HTTPPort > 0 || opts.HTTPSPort > 0 {
		OverrideListenerPorts(cfg, opts.HTTPPort, opts.HTTPSPort)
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
	if cfg.AIGateway != nil && cfg.AIGateway.Reporting != nil {
		applyAgentReportingChannel(cfg.AIGateway.Reporting.Usage, opts.ReportingBackend, opts.UsageAddress, opts.UsageInsecure, opts.KafkaBrokers, opts.KafkaUsageTopic, "aigw.usage.v1")
		applyAgentReportingChannel(cfg.AIGateway.Reporting.Billing, opts.ReportingBackend, opts.BillingAddress, opts.BillingInsecure, opts.KafkaBrokers, opts.KafkaBillingTopic, "aigw.billing.v1")
	}

	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return yaml.Marshal(cfg)
}

func applyAgentReportingChannel(
	ch *config.ReportChannelConfig,
	reportingBackend string,
	grpcAddr string,
	grpcInsecure bool,
	kafkaBrokers []string,
	kafkaTopic string,
	defaultTopic string,
) {
	if ch == nil {
		return
	}
	if strings.EqualFold(strings.TrimSpace(reportingBackend), "kafka") || ch.EffectiveBackend() == "kafka" {
		ch.Backend = "kafka"
		ch.GRPCAddress = ""
		ch.ServerName = ""
		ch.TLS = nil
		ch.Insecure = false
		if ch.Kafka == nil {
			ch.Kafka = &config.KafkaChannelConfig{}
		}
		if len(kafkaBrokers) > 0 {
			ch.Kafka.Brokers = append([]string(nil), kafkaBrokers...)
		}
		if strings.TrimSpace(kafkaTopic) != "" {
			ch.Kafka.Topic = strings.TrimSpace(kafkaTopic)
		} else if ch.Kafka.Topic == "" {
			ch.Kafka.Topic = defaultTopic
		}
		return
	}
	if grpcAddr != "" {
		ch.GRPCAddress = grpcAddr
		if grpcInsecure {
			ch.Insecure = true
			ch.TLS = nil
		}
	}
}

// OverrideListenerPorts rewrites the port of the HTTP and/or HTTPS ingress
// listeners in cfg while preserving each listener's bind host (e.g. 0.0.0.0).
func OverrideListenerPorts(cfg *config.Bootstrap, httpPort, httpsPort int) {
	if cfg == nil {
		return
	}
	if httpPort > 0 {
		idx := findListenerIndex(cfg.StaticResources.Listeners, "ai_ingress_http", false)
		if idx >= 0 {
			cfg.StaticResources.Listeners[idx].Address = replacePort(cfg.StaticResources.Listeners[idx].Address, httpPort)
		}
	}
	if httpsPort > 0 {
		idx := findListenerIndex(cfg.StaticResources.Listeners, "ai_ingress_https", true)
		if idx >= 0 {
			cfg.StaticResources.Listeners[idx].Address = replacePort(cfg.StaticResources.Listeners[idx].Address, httpsPort)
		}
	}
}

func findListenerIndex(listeners []config.Listener, preferredName string, wantTLS bool) int {
	for i := range listeners {
		if listeners[i].Name == preferredName {
			return i
		}
	}
	for i := range listeners {
		hasTLS := listeners[i].TLS != nil && listeners[i].TLS.Enabled
		if hasTLS == wantTLS {
			return i
		}
	}
	return -1
}

func replacePort(addr string, port int) string {
	host, _, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil || host == "" {
		host = "0.0.0.0"
	}
	return net.JoinHostPort(host, strconv.Itoa(port))
}
