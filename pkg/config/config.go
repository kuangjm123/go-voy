package config

import (
	"fmt"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Duration accepts Envoy style duration strings ("250ms", "15s", "1m") in
// YAML. Integer values are interpreted as milliseconds.
type Duration time.Duration

// Std returns the standard library duration.
func (d Duration) Std() time.Duration { return time.Duration(d) }

// OrDefault returns d, or def when d is zero.
func (d Duration) OrDefault(def time.Duration) time.Duration {
	if d == 0 {
		return def
	}
	return time.Duration(d)
}

// UnmarshalYAML implements yaml.Unmarshaler.
func (d *Duration) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode {
		return fmt.Errorf("duration must be a scalar")
	}
	if node.Tag == "!!int" {
		var ms int64
		if err := node.Decode(&ms); err != nil {
			return err
		}
		*d = Duration(time.Duration(ms) * time.Millisecond)
		return nil
	}
	var s string
	if err := node.Decode(&s); err != nil {
		return err
	}
	if s == "" {
		*d = 0
		return nil
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", s, err)
	}
	*d = Duration(v)
	return nil
}

// MarshalYAML implements yaml.Marshaler.
func (d Duration) MarshalYAML() (any, error) {
	return time.Duration(d).String(), nil
}

// Bootstrap is the process level configuration. It mirrors the parts of
// envoy.config.bootstrap.v3.Bootstrap that the framework implements today.
type Bootstrap struct {
	Node            Node             `yaml:"node"`
	Admin           Admin            `yaml:"admin"`
	Istio           IstioConfig      `yaml:"istio"`
	AIGateway       *AIGatewayConfig `yaml:"ai_gateway"`
	StaticResources StaticResources  `yaml:"static_resources"`
}

// AIGatewayConfig holds data-plane local infrastructure settings (never xDS).
type AIGatewayConfig struct {
	PolicyStore *PolicyStoreConfig `yaml:"policy_store"`
	Reporting   *ReportingConfig   `yaml:"reporting"`
	Security    *SecurityConfig    `yaml:"security"`
}

// SecurityConfig configures SSRF protections and request/fallback bounds.
type SecurityConfig struct {
	AllowedProviderDomains []string `yaml:"allowed_provider_domains"`
	BlockPrivateIPs        bool     `yaml:"block_private_ips"`
	RequireAuth            *bool    `yaml:"require_auth,omitempty"`
	MaxJSONDepth           int      `yaml:"max_json_depth"`
	MaxModelLength         int      `yaml:"max_model_length"`
	MaxFallbackAttempts    int      `yaml:"max_fallback_attempts"`
	MaxRetryAfter          Duration `yaml:"max_retry_after"`
}

// ReportingConfig configures the independent Usage and Billing reporting channels.
type ReportingConfig struct {
	Usage   *ReportChannelConfig `yaml:"usage"`
	Billing *ReportChannelConfig `yaml:"billing"`
}

// ReportChannelConfig configures one Usage or Billing reporting channel
// backed by persistent local FileOutbox over either unary batch gRPC or Kafka.
type ReportChannelConfig struct {
	Backend        string              `yaml:"backend,omitempty"` // "grpc" (default) | "kafka"
	GRPCAddress    string              `yaml:"grpc_address,omitempty"`
	ServerName     string              `yaml:"server_name,omitempty"`
	TLS            *ADSTLSConfig       `yaml:"tls,omitempty"`
	Insecure       bool                `yaml:"insecure,omitempty"`
	Kafka          *KafkaChannelConfig `yaml:"kafka,omitempty"`
	BatchSize      int                 `yaml:"batch_size,omitempty"`
	FlushInterval  Duration            `yaml:"flush_interval,omitempty"`
	RequestTimeout Duration            `yaml:"request_timeout,omitempty"`
	OutboxDir      string              `yaml:"outbox_dir,omitempty"`
	MaxOutboxBytes int64               `yaml:"max_outbox_bytes,omitempty"`
	MaxQueueItems  int                 `yaml:"max_queue_items,omitempty"`
}

// EffectiveBackend returns the normalized reporting backend ("grpc" or "kafka").
func (c *ReportChannelConfig) EffectiveBackend() string {
	if c == nil {
		return "grpc"
	}
	if b := strings.ToLower(strings.TrimSpace(c.Backend)); b != "" {
		return b
	}
	if c.Kafka != nil && len(c.Kafka.Brokers) > 0 && strings.TrimSpace(c.GRPCAddress) == "" {
		return "kafka"
	}
	return "grpc"
}

// KafkaChannelConfig configures Kafka producer settings for one reporting channel.
type KafkaChannelConfig struct {
	Brokers      []string         `yaml:"brokers"`
	Topic        string           `yaml:"topic"`
	ClientID     string           `yaml:"client_id,omitempty"`
	RequiredAcks string           `yaml:"required_acks,omitempty"` // "all" | "leader" | "none"
	Compression  string           `yaml:"compression,omitempty"`   // "snappy" | "lz4" | "gzip" | "none"
	TLS          *KafkaTLSConfig  `yaml:"tls,omitempty"`
	SASL         *KafkaSASLConfig `yaml:"sasl,omitempty"`
}

// KafkaTLSConfig holds TLS/mTLS file paths for Kafka connections.
type KafkaTLSConfig struct {
	Enabled            bool   `yaml:"enabled"`
	CAFile             string `yaml:"ca_file,omitempty"`
	CertFile           string `yaml:"cert_file,omitempty"`
	KeyFile            string `yaml:"key_file,omitempty"`
	InsecureSkipVerify bool   `yaml:"insecure_skip_verify,omitempty"`
}

// KafkaSASLConfig references SASL credentials via environment variable names.
type KafkaSASLConfig struct {
	Mechanism   string `yaml:"mechanism"` // "PLAIN" | "SCRAM-SHA-256" | "SCRAM-SHA-512"
	UsernameEnv string `yaml:"username_env"`
	PasswordEnv string `yaml:"password_env"`
}

// SASLUsernameEnv returns the configured username env var name.
func (s *KafkaSASLConfig) SASLUsernameEnv() string {
	if s == nil || strings.TrimSpace(s.UsernameEnv) == "" {
		return "AIGW_KAFKA_SASL_USERNAME"
	}
	return strings.TrimSpace(s.UsernameEnv)
}

// SASLPasswordEnv returns the configured password env var name.
func (s *KafkaSASLConfig) SASLPasswordEnv() string {
	if s == nil || strings.TrimSpace(s.PasswordEnv) == "" {
		return "AIGW_KAFKA_SASL_PASSWORD"
	}
	return strings.TrimSpace(s.PasswordEnv)
}

// PolicyStoreConfig configures the rate-limit and quota policy backend.
type PolicyStoreConfig struct {
	Redis       *RedisConfig `yaml:"redis"`
	ActiveNodes int          `yaml:"active_nodes"`
}

// RedisConfig configures the local Redis connection for policy enforcement.
// Credentials are referenced by environment variable name and never stored in
// Bootstrap.
type RedisConfig struct {
	Address            string   `yaml:"address"`
	DB                 int      `yaml:"db"`
	UsernameEnv        string   `yaml:"username_env"`
	PasswordEnv        string   `yaml:"password_env"`
	TLSCAFile          string   `yaml:"tls_ca_file"`
	OperationTimeout   Duration `yaml:"operation_timeout"`
	ReceiptTTL         Duration `yaml:"receipt_ttl,omitempty"`
	TerminalReceiptTTL Duration `yaml:"terminal_receipt_ttl,omitempty"`
}

// Redacted returns a shallow copy safe for admin /config_dump output with
// sensitive local credential references masked.
func (b *Bootstrap) Redacted() *Bootstrap {
	if b == nil {
		return nil
	}
	cp := *b
	if b.Istio.ADS != nil {
		adsCopy := *b.Istio.ADS
		if b.Istio.ADS.TLS != nil {
			tlsCopy := *b.Istio.ADS.TLS
			if tlsCopy.KeyFile != "" {
				tlsCopy.KeyFile = "[REDACTED]"
			}
			adsCopy.TLS = &tlsCopy
		}
		cp.Istio.ADS = &adsCopy
	}
	if len(b.StaticResources.Clusters) > 0 {
		clustersCopy := make([]Cluster, len(b.StaticResources.Clusters))
		copy(clustersCopy, b.StaticResources.Clusters)
		for i := range clustersCopy {
			if clustersCopy[i].TLS != nil {
				tlsCopy := *clustersCopy[i].TLS
				if tlsCopy.KeyFile != "" {
					tlsCopy.KeyFile = "[REDACTED]"
				}
				clustersCopy[i].TLS = &tlsCopy
			}
		}
		cp.StaticResources.Clusters = clustersCopy
	}
	if len(b.StaticResources.Listeners) > 0 {
		listenersCopy := make([]Listener, len(b.StaticResources.Listeners))
		copy(listenersCopy, b.StaticResources.Listeners)
		for i := range listenersCopy {
			if listenersCopy[i].TLS != nil {
				tlsCopy := *listenersCopy[i].TLS
				if tlsCopy.KeyFile != "" {
					tlsCopy.KeyFile = "[REDACTED]"
				}
				listenersCopy[i].TLS = &tlsCopy
			}
			if len(listenersCopy[i].FilterChains) > 0 {
				fcCopy := make([]FilterChain, len(listenersCopy[i].FilterChains))
				copy(fcCopy, listenersCopy[i].FilterChains)
				for j := range fcCopy {
					if fcCopy[j].TLS != nil {
						tlsCopy := *fcCopy[j].TLS
						if tlsCopy.KeyFile != "" {
							tlsCopy.KeyFile = "[REDACTED]"
						}
						fcCopy[j].TLS = &tlsCopy
					}
				}
				listenersCopy[i].FilterChains = fcCopy
			}
		}
		cp.StaticResources.Listeners = listenersCopy
	}
	if b.AIGateway != nil && b.AIGateway.Reporting != nil {
		gwCopy := *b.AIGateway
		repCopy := *b.AIGateway.Reporting
		redactChan := func(ch *ReportChannelConfig) *ReportChannelConfig {
			if ch == nil {
				return nil
			}
			c := *ch
			if ch.TLS != nil {
				tlsCopy := *ch.TLS
				if tlsCopy.KeyFile != "" {
					tlsCopy.KeyFile = "[REDACTED]"
				}
				c.TLS = &tlsCopy
			}
			if ch.Kafka != nil {
				kCopy := *ch.Kafka
				if len(ch.Kafka.Brokers) > 0 {
					kCopy.Brokers = append([]string(nil), ch.Kafka.Brokers...)
				}
				if ch.Kafka.TLS != nil {
					ktCopy := *ch.Kafka.TLS
					if ktCopy.KeyFile != "" {
						ktCopy.KeyFile = "[REDACTED]"
					}
					kCopy.TLS = &ktCopy
				}
				if ch.Kafka.SASL != nil {
					ksCopy := *ch.Kafka.SASL
					kCopy.SASL = &ksCopy
				}
				c.Kafka = &kCopy
			}
			return &c
		}
		repCopy.Usage = redactChan(repCopy.Usage)
		repCopy.Billing = redactChan(repCopy.Billing)
		gwCopy.Reporting = &repCopy
		cp.AIGateway = &gwCopy
	}
	return &cp
}

// IstioConfig configures dynamic xDS/ADS connectivity for the data plane.
type IstioConfig struct {
	ADS *ADSConfig `yaml:"ads"`
}

// ADSConfig configures the Delta ADS management server connection.
type ADSConfig struct {
	Address             string        `yaml:"address"`
	ServerName          string        `yaml:"server_name"`
	TLS                 *ADSTLSConfig `yaml:"tls"`
	Insecure            bool          `yaml:"insecure"`
	InitialFetchTimeout Duration      `yaml:"initial_fetch_timeout"`
	BackoffBase         Duration      `yaml:"backoff_base"`
	BackoffMax          Duration      `yaml:"backoff_max"`
	EnableLDS           bool          `yaml:"enable_lds,omitempty"`
}

// ADSTLSConfig holds local file paths for ADS TLS / mTLS authentication.
type ADSTLSConfig struct {
	CAFile   string `yaml:"ca_file"`
	CertFile string `yaml:"cert_file"`
	KeyFile  string `yaml:"key_file"`
}

// Node identifies this proxy instance to a management server.
type Node struct {
	ID      string `yaml:"id"`
	Cluster string `yaml:"cluster"`
}

// Admin configures the local administration HTTP server.
type Admin struct {
	Address string `yaml:"address"`
	// AccessLogPath is currently unused; admin requests can be logged by
	// enabling this in a later phase.
	AccessLogPath string `yaml:"access_log_path"`
}

// StaticResources contains listeners and clusters loaded at startup.
type StaticResources struct {
	Listeners []Listener `yaml:"listeners"`
	Clusters  []Cluster  `yaml:"clusters"`
}

// DownstreamTLSConfig configures TLS/mTLS termination for a static listener.
type DownstreamTLSConfig struct {
	Enabled                 bool     `yaml:"enabled"`
	CertFile                string   `yaml:"cert_file"`
	KeyFile                 string   `yaml:"key_file"`
	CAFile                  string   `yaml:"ca_file"`
	ServerCertificateSecret string   `yaml:"server_certificate_secret"`
	ValidationContextSecret string   `yaml:"validation_context_secret"`
	RequireClientCert       bool     `yaml:"require_client_cert"`
	ALPNProtocols           []string `yaml:"alpn_protocols"`
	MinVersion              string   `yaml:"min_version"`
}

// Listener is a static listener definition.
type Listener struct {
	Name                     string               `yaml:"name"`
	Address                  string               `yaml:"address"`
	TLS                      *DownstreamTLSConfig `yaml:"tls"`
	MaxConcurrentConnections int                  `yaml:"max_concurrent_connections"`
	FilterChains             []FilterChain        `yaml:"filter_chains"`
}

// FilterChainMatch specifies connection-level match criteria for selecting a FilterChain.
type FilterChainMatch struct {
	DestinationPort      uint32   `yaml:"destination_port,omitempty"`
	ServerNames          []string `yaml:"server_names,omitempty"`
	TransportProtocol    string   `yaml:"transport_protocol,omitempty"`
	ApplicationProtocols []string `yaml:"application_protocols,omitempty"`
}

// FilterChain is a list of network filters and the match conditions that
// select it.
type FilterChain struct {
	Name    string               `yaml:"name"`
	Match   *FilterChainMatch    `yaml:"filter_chain_match,omitempty"`
	TLS     *DownstreamTLSConfig `yaml:"tls,omitempty"`
	Filters []FilterConfig       `yaml:"filters"`
}

// FilterConfig is one named extension with an opaque typed_config.
type FilterConfig struct {
	Name        string    `yaml:"name"`
	TypedConfig yaml.Node `yaml:"typed_config"`
}

// Decode decodes TypedConfig into v.
func (f *FilterConfig) Decode(v any) error {
	if f.TypedConfig.Kind == 0 {
		return nil
	}
	return f.TypedConfig.Decode(v)
}

// UpstreamTLSConfig configures TLS/mTLS for an upstream cluster.
type UpstreamTLSConfig struct {
	Enabled                 bool   `yaml:"enabled"`
	SNI                     string `yaml:"sni"`
	CAFile                  string `yaml:"ca_file"`
	CertFile                string `yaml:"cert_file"`
	KeyFile                 string `yaml:"key_file"`
	ValidationContextSecret string `yaml:"validation_context_secret"`
	ClientCertificateSecret string `yaml:"client_certificate_secret"`
	UseSystemRoots          bool   `yaml:"use_system_roots"`
}

// ProviderClusterMeta holds AI provider metadata attached to a CDS cluster.
type ProviderClusterMeta struct {
	Provider          string `yaml:"provider"`
	BaseURL           string `yaml:"base_url"`
	APIStyle          string `yaml:"api_style"`
	SupportsStreaming bool   `yaml:"supports_streaming"`
}

// Cluster is a static or dynamic upstream cluster.
type Cluster struct {
	Name                     string               `yaml:"name"`
	Type                     string               `yaml:"type"`
	EDSServiceName           string               `yaml:"eds_service_name"`
	LBPolicy                 string               `yaml:"lb_policy"`
	ConnectTimeout           Duration             `yaml:"connect_timeout"`
	LoadAssignment           LoadAssignment       `yaml:"load_assignment"`
	HealthChecks             []HealthCheck        `yaml:"health_checks"`
	MaxRequestsPerConnection int                  `yaml:"max_requests_per_connection"`
	MaxConnections           int                  `yaml:"max_connections"`
	IdleTimeout              Duration             `yaml:"idle_timeout"`
	MaxResponseBytes         int                  `yaml:"max_response_bytes"`
	TLS                      *UpstreamTLSConfig   `yaml:"tls"`
	Provider                 *ProviderClusterMeta `yaml:"provider"`
}

// LoadAssignment contains inline endpoints for a static cluster. In the EDS
// phase this will be replaced by a dynamic endpoint set.
type LoadAssignment struct {
	ClusterName string              `yaml:"cluster_name"`
	Endpoints   []LocalityEndpoints `yaml:"endpoints"`
}

// LocalityEndpoints groups endpoints by locality. Locality aware load
// balancing is not implemented yet.
type LocalityEndpoints struct {
	Locality    Locality     `yaml:"locality"`
	LBEndpoints []LBEndpoint `yaml:"lb_endpoints"`
}

// Locality identifies a zone/region/sub-zone.
type Locality struct {
	Region  string `yaml:"region"`
	Zone    string `yaml:"zone"`
	SubZone string `yaml:"sub_zone"`
}

// LBEndpoint is one endpoint with optional weight and metadata.
type LBEndpoint struct {
	Endpoint Endpoint          `yaml:"endpoint"`
	Weight   uint32            `yaml:"load_balancing_weight"`
	Metadata map[string]string `yaml:"metadata"`
}

// Endpoint is an upstream address.
type Endpoint struct {
	Address Address `yaml:"address"`
}

// Address wraps a socket address.
type Address struct {
	SocketAddress SocketAddress `yaml:"socket_address"`
}

// SocketAddress is host:port.
type SocketAddress struct {
	Address   string `yaml:"address"`
	PortValue uint32 `yaml:"port_value"`
}

// HealthCheck configures active health checking for a cluster.
type HealthCheck struct {
	Timeout            Duration         `yaml:"timeout"`
	Interval           Duration         `yaml:"interval"`
	UnhealthyThreshold uint32           `yaml:"unhealthy_threshold"`
	HealthyThreshold   uint32           `yaml:"healthy_threshold"`
	HTTPHealthCheck    *HTTPHealthCheck `yaml:"http_health_check"`
	TCPHealthCheck     *TCPHealthCheck  `yaml:"tcp_health_check"`
}

// HTTPHealthCheck performs a GET request and treats 2xx as healthy.
type HTTPHealthCheck struct {
	Path string `yaml:"path"`
	Host string `yaml:"host"`
}

// TCPHealthCheck considers a successful TCP connect healthy.
type TCPHealthCheck struct{}

// RouteConfig is the static route table used by the router filter.
type RouteConfig struct {
	Name         string        `yaml:"name"`
	VirtualHosts []VirtualHost `yaml:"virtual_hosts"`
}

// VirtualHost matches requests by Host/Authority.
type VirtualHost struct {
	Name    string   `yaml:"name"`
	Domains []string `yaml:"domains"`
	Routes  []Route  `yaml:"routes"`
}

// Route is one match/action pair.
type Route struct {
	Name  string      `yaml:"name"`
	Match RouteMatch  `yaml:"match"`
	Route RouteAction `yaml:"route"`
}

// RouteMatch selects a route. Prefix, Path and Regex are mutually optional;
// an empty match matches everything.
type RouteMatch struct {
	Prefix  string          `yaml:"prefix"`
	Path    string          `yaml:"path"`
	Regex   string          `yaml:"regex"`
	Headers []HeaderMatcher `yaml:"headers"`
}

// HeaderMatcher matches one request header.
type HeaderMatcher struct {
	Name         string `yaml:"name"`
	ExactMatch   string `yaml:"exact_match"`
	PrefixMatch  string `yaml:"prefix_match"`
	SuffixMatch  string `yaml:"suffix_match"`
	RegexMatch   string `yaml:"regex_match"`
	PresentMatch *bool  `yaml:"present_match"`
}

// ModelRoute selects a provider pool for a specific requested model.
type ModelRoute struct {
	Model        string `yaml:"model"`
	ProviderPool string `yaml:"provider_pool"`
}

// AIRouteConfig holds AI Gateway routing metadata attached to an RDS route.
type AIRouteConfig struct {
	ProviderPool      string       `yaml:"provider_pool"`
	FallbackPolicy    string       `yaml:"fallback_policy"`
	RateLimitPolicies []string     `yaml:"rate_limit_policies"`
	ModelRoutes       []ModelRoute `yaml:"model_routes"`
	UpstreamModel     string       `yaml:"upstream_model"`
	AllowStreaming    bool         `yaml:"allow_streaming"`
}

// RouteAction describes how a matched request is forwarded.
type RouteAction struct {
	Cluster     string         `yaml:"cluster"`
	Timeout     Duration       `yaml:"timeout"`
	RetryPolicy *RetryPolicy   `yaml:"retry_policy"`
	AI          *AIRouteConfig `yaml:"ai"`

	PrefixRewrite string `yaml:"prefix_rewrite"`
	HostRewrite   string `yaml:"host_rewrite"`

	RequestHeadersToAdd     map[string]string `yaml:"request_headers_to_add"`
	RequestHeadersToRemove  []string          `yaml:"request_headers_to_remove"`
	ResponseHeadersToAdd    map[string]string `yaml:"response_headers_to_add"`
	ResponseHeadersToRemove []string          `yaml:"response_headers_to_remove"`
}

// RetryPolicy configures upstream retries.
type RetryPolicy struct {
	RetryOn       string   `yaml:"retry_on"`
	NumRetries    uint32   `yaml:"num_retries"`
	PerTryTimeout Duration `yaml:"per_try_timeout"`
}

// HTTPFilterConfig is one HTTP filter in the connection manager chain.
type HTTPFilterConfig struct {
	Name        string    `yaml:"name"`
	TypedConfig yaml.Node `yaml:"typed_config"`
}

// Decode decodes TypedConfig into v.
func (f *HTTPFilterConfig) Decode(v any) error {
	if f.TypedConfig.Kind == 0 {
		return nil
	}
	return f.TypedConfig.Decode(v)
}

// AccessLogConfig is one access logger extension.
type AccessLogConfig struct {
	Name        string    `yaml:"name"`
	TypedConfig yaml.Node `yaml:"typed_config"`
}

// Decode decodes TypedConfig into v.
func (f *AccessLogConfig) Decode(v any) error {
	if f.TypedConfig.Kind == 0 {
		return nil
	}
	return f.TypedConfig.Decode(v)
}
