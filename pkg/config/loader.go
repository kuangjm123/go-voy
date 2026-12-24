package config

import (
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Load reads, decodes, defaults and validates a bootstrap file.
func Load(path string) (*Bootstrap, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read bootstrap %q: %w", path, err)
	}
	return Parse(data)
}

// Parse decodes, defaults and validates a bootstrap document.
func Parse(data []byte) (*Bootstrap, error) {
	cfg := &Bootstrap{}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("decode bootstrap: %w", err)
	}
	cfg.ApplyDefaults()
	cfg.ApplyEnvOverrides()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// ApplyEnvOverrides applies Higress-style Pod/container environment variable
// overrides (e.g. control-plane DNS host/port, POD_NAME, Redis/Ingest DNS) on
// top of the static bootstrap configuration.
func (b *Bootstrap) ApplyEnvOverrides() {
	if v := strings.TrimSpace(os.Getenv("AIGW_NODE_ID")); v != "" {
		b.Node.ID = v
	} else if v := strings.TrimSpace(os.Getenv("POD_NAME")); v != "" {
		b.Node.ID = v
	}
	if v := strings.TrimSpace(os.Getenv("AIGW_NODE_CLUSTER")); v != "" {
		b.Node.Cluster = v
	}
	if v := strings.TrimSpace(os.Getenv("AIGW_ADMIN_ADDRESS")); v != "" {
		b.Admin.Address = v
	}

	cpHost := strings.TrimSpace(os.Getenv("AIGW_CONTROL_PLANE_HOST"))
	cpPort := strings.TrimSpace(os.Getenv("AIGW_CONTROL_PLANE_PORT"))
	if cpPort == "" {
		cpPort = "18010"
	}

	if v := strings.TrimSpace(os.Getenv("AIGW_ADS_ADDRESS")); v != "" {
		if b.Istio.ADS == nil {
			b.Istio.ADS = &ADSConfig{}
		}
		b.Istio.ADS.Address = v
	} else if cpHost != "" {
		if b.Istio.ADS == nil {
			b.Istio.ADS = &ADSConfig{}
		}
		b.Istio.ADS.Address = net.JoinHostPort(cpHost, cpPort)
	}

	if v := strings.TrimSpace(os.Getenv("AIGW_ADS_INSECURE")); v != "" && b.Istio.ADS != nil {
		b.Istio.ADS.Insecure = strings.EqualFold(v, "true") || v == "1"
	}

	if b.AIGateway != nil {
		if b.AIGateway.PolicyStore != nil && b.AIGateway.PolicyStore.Redis != nil {
			if v := strings.TrimSpace(os.Getenv("AIGW_REDIS_ADDRESS")); v != "" {
				b.AIGateway.PolicyStore.Redis.Address = v
			}
		}
		if b.AIGateway.Reporting != nil {
			applyReportChannelEnv("usage", b.AIGateway.Reporting.Usage, cpHost, "AIGW_USAGE_GRPC_ADDRESS", "AIGW_USAGE_PORT", "18011", "AIGW_USAGE_BACKEND", "AIGW_KAFKA_USAGE_TOPIC", "aigw.usage.v1", "AIGW_KAFKA_USAGE_REQUIRED_ACKS")
			applyReportChannelEnv("billing", b.AIGateway.Reporting.Billing, cpHost, "AIGW_BILLING_GRPC_ADDRESS", "AIGW_BILLING_PORT", "18012", "AIGW_BILLING_BACKEND", "AIGW_KAFKA_BILLING_TOPIC", "aigw.billing.v1", "AIGW_KAFKA_BILLING_REQUIRED_ACKS")
		}
	}
}

// ApplyDefaults fills in values that Envoy normally derives from proto
// defaults. Keeping defaults here makes the runtime constructors simple.
func (b *Bootstrap) ApplyDefaults() {
	if b.Admin.Address == "" {
		b.Admin.Address = "127.0.0.1:9901"
	}
	for i := range b.StaticResources.Clusters {
		c := &b.StaticResources.Clusters[i]
		if c.Type == "" {
			c.Type = "STATIC"
		}
		if c.LBPolicy == "" {
			c.LBPolicy = "ROUND_ROBIN"
		}
		if c.ConnectTimeout == 0 {
			c.ConnectTimeout = Duration(time.Second)
		}
		if c.MaxConnections <= 0 {
			c.MaxConnections = 1024
		}
		if c.IdleTimeout == 0 {
			c.IdleTimeout = Duration(60 * time.Second)
		}
		for j := range c.HealthChecks {
			h := &c.HealthChecks[j]
			if h.Timeout == 0 {
				h.Timeout = Duration(time.Second)
			}
			if h.Interval == 0 {
				h.Interval = Duration(5 * time.Second)
			}
			if h.UnhealthyThreshold == 0 {
				h.UnhealthyThreshold = 3
			}
			if h.HealthyThreshold == 0 {
				h.HealthyThreshold = 2
			}
			if h.HTTPHealthCheck != nil && h.HTTPHealthCheck.Path == "" {
				h.HTTPHealthCheck.Path = "/"
			}
		}
	}
	for i := range b.StaticResources.Listeners {
		b.StaticResources.Listeners[i].ApplyDefaults()
	}
}

// ApplyDefaults populates zero fields on a single Listener.
func (l *Listener) ApplyDefaults() {
	if l.TLS != nil && (l.TLS.Enabled || l.TLS.CertFile != "" || l.TLS.KeyFile != "" || l.TLS.ServerCertificateSecret != "" || l.TLS.ValidationContextSecret != "" || l.TLS.CAFile != "") {
		l.TLS.Enabled = true
		if len(l.TLS.ALPNProtocols) == 0 {
			l.TLS.ALPNProtocols = []string{"h2", "http/1.1"}
		}
		if l.TLS.MinVersion == "" {
			l.TLS.MinVersion = "TLS12"
		}
	}
	for j := range l.FilterChains {
		fc := &l.FilterChains[j]
		if fc.Name == "" {
			fc.Name = fmt.Sprintf("%s-chain-%d", l.Name, j)
		}
	}
}

// Validate performs structural validation. Extension specific validation is
// done by the server while constructing factories.
func (b *Bootstrap) Validate() error {
	if len(b.StaticResources.Listeners) == 0 && (b.Istio.ADS == nil || b.Istio.ADS.Address == "") {
		return fmt.Errorf("bootstrap has no static listeners and no istio.ads.address configured")
	}

	if err := validateIstio(b); err != nil {
		return err
	}
	if err := validateAIGateway(b); err != nil {
		return err
	}

	clusterNames := make(map[string]struct{}, len(b.StaticResources.Clusters))
	for i, c := range b.StaticResources.Clusters {
		if c.Name == "" {
			return fmt.Errorf("static_resources.clusters[%d]: name is required", i)
		}
		if _, ok := clusterNames[c.Name]; ok {
			return fmt.Errorf("duplicate cluster %q", c.Name)
		}
		clusterNames[c.Name] = struct{}{}
		switch strings.ToUpper(c.Type) {
		case "STATIC", "STRICT_DNS":
		default:
			return fmt.Errorf("cluster %q: unsupported type %q (supported: STATIC, STRICT_DNS)", c.Name, c.Type)
		}
		if strings.EqualFold(c.Type, "STATIC") && len(c.LoadAssignment.Endpoints) == 0 {
			return fmt.Errorf("cluster %q: static cluster has no endpoints", c.Name)
		}
		switch strings.ToUpper(c.LBPolicy) {
		case "ROUND_ROBIN", "LEAST_REQUEST", "RANDOM", "PREFIX_AFFINITY", "KV_CACHE_AFFINITY":
		default:
			return fmt.Errorf("cluster %q: unsupported lb_policy %q", c.Name, c.LBPolicy)
		}
		for j, locality := range c.LoadAssignment.Endpoints {
			for k, ep := range locality.LBEndpoints {
				addr := ep.Endpoint.Address.SocketAddress
				if addr.Address == "" {
					return fmt.Errorf("cluster %q: endpoints[%d].lb_endpoints[%d]: address is required", c.Name, j, k)
				}
				if addr.PortValue == 0 || addr.PortValue > 65535 {
					return fmt.Errorf("cluster %q: endpoints[%d].lb_endpoints[%d]: invalid port %d", c.Name, j, k, addr.PortValue)
				}
			}
		}
	}

	listenerNames := make(map[string]struct{}, len(b.StaticResources.Listeners))
	for i, l := range b.StaticResources.Listeners {
		if l.Name == "" {
			return fmt.Errorf("static_resources.listeners[%d]: name is required", i)
		}
		if _, ok := listenerNames[l.Name]; ok {
			return fmt.Errorf("duplicate listener %q", l.Name)
		}
		listenerNames[l.Name] = struct{}{}
		if _, _, err := net.SplitHostPort(l.Address); err != nil {
			return fmt.Errorf("listener %q: invalid address %q: %w", l.Name, l.Address, err)
		}
		if l.MaxConcurrentConnections < 0 {
			return fmt.Errorf("listener %q: max_concurrent_connections must be >= 0", l.Name)
		}
		if l.TLS != nil && l.TLS.Enabled {
			if l.TLS.ServerCertificateSecret == "" && (l.TLS.CertFile == "" || l.TLS.KeyFile == "") {
				return fmt.Errorf("listener %q: tls requires server_certificate_secret or both cert_file and key_file", l.Name)
			}
			if (l.TLS.ServerCertificateSecret != "" || l.TLS.ValidationContextSecret != "") && b.Istio.ADS == nil {
				return fmt.Errorf("listener %q: tls sds secret requires istio.ads configuration", l.Name)
			}
			switch strings.ToUpper(l.TLS.MinVersion) {
			case "", "TLS12", "TLS13":
			default:
				return fmt.Errorf("listener %q: unsupported tls min_version %q", l.Name, l.TLS.MinVersion)
			}
		}
		if len(l.FilterChains) == 0 {
			return fmt.Errorf("listener %q: at least one filter chain is required", l.Name)
		}
		for j, fc := range l.FilterChains {
			if len(fc.Filters) == 0 {
				return fmt.Errorf("listener %q: filter_chains[%d] has no filters", l.Name, j)
			}
			for k, f := range fc.Filters {
				if f.Name == "" {
					return fmt.Errorf("listener %q: filter_chains[%d].filters[%d]: name is required", l.Name, j, k)
				}
			}
		}
	}
	return nil
}

func validateIstio(b *Bootstrap) error {
	if b.Istio.ADS == nil {
		return nil
	}
	adsCfg := b.Istio.ADS
	if b.Node.ID == "" || b.Node.Cluster == "" {
		return fmt.Errorf("istio.ads: node.id and node.cluster are required")
	}
	if adsCfg.Address == "" {
		return fmt.Errorf("istio.ads: address is required")
	}
	if !strings.HasPrefix(adsCfg.Address, "unix://") {
		if _, _, err := net.SplitHostPort(adsCfg.Address); err != nil {
			return fmt.Errorf("istio.ads: invalid address %q: %w", adsCfg.Address, err)
		}
	}
	if adsCfg.TLS != nil {
		if adsCfg.Insecure {
			return fmt.Errorf("istio.ads: tls and insecure cannot both be set")
		}
		if adsCfg.TLS.CAFile == "" {
			return fmt.Errorf("istio.ads.tls: ca_file is required")
		}
		if (adsCfg.TLS.CertFile == "") != (adsCfg.TLS.KeyFile == "") {
			return fmt.Errorf("istio.ads.tls: cert_file and key_file must be set together")
		}
	} else if !adsCfg.Insecure {
		return fmt.Errorf("istio.ads: either tls or insecure: true is required")
	}
	if adsCfg.InitialFetchTimeout < 0 {
		return fmt.Errorf("istio.ads: initial_fetch_timeout must be >= 0")
	}
	if (adsCfg.BackoffBase == 0) != (adsCfg.BackoffMax == 0) {
		return fmt.Errorf("istio.ads: backoff_base and backoff_max must be set together")
	}
	if adsCfg.BackoffBase < 0 || adsCfg.BackoffMax < 0 {
		return fmt.Errorf("istio.ads: backoff durations must be >= 0")
	}
	if adsCfg.BackoffBase > 0 && adsCfg.BackoffMax < adsCfg.BackoffBase {
		return fmt.Errorf("istio.ads: backoff_max (%s) must be >= backoff_base (%s)", adsCfg.BackoffMax.Std(), adsCfg.BackoffBase.Std())
	}
	for i, rt := range adsCfg.RequiredTypes {
		switch strings.ToUpper(rt) {
		case "LDS", "CDS", "RDS", "EDS", "SDS",
			"TEAM_MEMBER", "VIRTUAL_KEY", "PROVIDER_POOL", "FALLBACK", "RATE_LIMIT", "QUOTA",
			"TYPE.GOOGLEAPIS.COM/ENVOY.CONFIG.LISTENER.V3.LISTENER",
			"TYPE.GOOGLEAPIS.COM/ENVOY.CONFIG.CLUSTER.V3.CLUSTER",
			"TYPE.GOOGLEAPIS.COM/ENVOY.CONFIG.ROUTE.V3.ROUTECONFIGURATION",
			"TYPE.GOOGLEAPIS.COM/ENVOY.CONFIG.ENDPOINT.V3.CLUSTERLOADASSIGNMENT",
			"TYPE.GOOGLEAPIS.COM/ENVOY.EXTENSIONS.TRANSPORT_SOCKETS.TLS.V3.SECRET",
			"TYPE.GOOGLEAPIS.COM/GOVOY.AIGW.V1.TEAMMEMBERCONFIG",
			"TYPE.GOOGLEAPIS.COM/GOVOY.AIGW.V1.VIRTUALKEYCONFIG",
			"TYPE.GOOGLEAPIS.COM/GOVOY.AIGW.V1.PROVIDERPOOL",
			"TYPE.GOOGLEAPIS.COM/GOVOY.AIGW.V1.FALLBACKPOLICY",
			"TYPE.GOOGLEAPIS.COM/GOVOY.AIGW.V1.RATELIMITPOLICY",
			"TYPE.GOOGLEAPIS.COM/GOVOY.AIGW.V1.QUOTAPOLICY":
		default:
			return fmt.Errorf("istio.ads: required_types[%d]: unsupported type %q", i, rt)
		}
	}
	return nil
}

func validateAIGateway(b *Bootstrap) error {
	if b.AIGateway == nil {
		return nil
	}
	if b.AIGateway.PolicyStore != nil && b.AIGateway.PolicyStore.Redis != nil {
		r := b.AIGateway.PolicyStore.Redis
		if r.Address == "" {
			return fmt.Errorf("ai_gateway.policy_store.redis: address is required")
		}
		if _, _, err := net.SplitHostPort(r.Address); err != nil {
			return fmt.Errorf("ai_gateway.policy_store.redis: invalid address %q: %w", r.Address, err)
		}
		if r.DB < 0 {
			return fmt.Errorf("ai_gateway.policy_store.redis: db must be >= 0")
		}
		if r.OperationTimeout < 0 {
			return fmt.Errorf("ai_gateway.policy_store.redis: operation_timeout must be >= 0")
		}
	}
	if b.AIGateway.Reporting != nil {
		if err := validateReportChannel("usage", b.AIGateway.Reporting.Usage, false); err != nil {
			return err
		}
		if err := validateReportChannel("billing", b.AIGateway.Reporting.Billing, true); err != nil {
			return err
		}
	}
	if s := b.AIGateway.Security; s != nil {
		if s.MaxJSONDepth < 0 || s.MaxModelLength < 0 || s.MaxFallbackAttempts < 0 || s.MaxRetryAfter < 0 {
			return fmt.Errorf("ai_gateway.security: limits and durations must be >= 0")
		}
	}
	return nil
}

func applyReportChannelEnv(
	_ string,
	ch *ReportChannelConfig,
	cpHost string,
	grpcAddrEnv, grpcPortEnv, defaultPort string,
	chanBackendEnv, topicEnv, defaultTopic, acksEnv string,
) {
	if ch == nil {
		return
	}
	envBackend := strings.ToLower(strings.TrimSpace(os.Getenv(chanBackendEnv)))
	if envBackend == "" {
		envBackend = strings.ToLower(strings.TrimSpace(os.Getenv("AIGW_REPORTING_BACKEND")))
	}
	if envBackend != "" {
		ch.Backend = envBackend
	}

	brokers := splitCSVEnv(os.Getenv("AIGW_KAFKA_BROKERS"))
	envSwitchedToKafka := envBackend == "kafka" ||
		(strings.TrimSpace(ch.Backend) == "" && len(brokers) > 0 && strings.TrimSpace(os.Getenv(grpcAddrEnv)) == "")
	if envSwitchedToKafka {
		ch.Backend = "kafka"
		ch.GRPCAddress = ""
		ch.ServerName = ""
		ch.TLS = nil
		ch.Insecure = false
	}

	if ch.EffectiveBackend() == "kafka" {
		if ch.Kafka == nil {
			ch.Kafka = &KafkaChannelConfig{}
		}
		if len(brokers) > 0 {
			ch.Kafka.Brokers = brokers
		}
		if v := strings.TrimSpace(os.Getenv(topicEnv)); v != "" {
			ch.Kafka.Topic = v
		} else if ch.Kafka.Topic == "" {
			ch.Kafka.Topic = defaultTopic
		}
		if v := strings.TrimSpace(os.Getenv("AIGW_KAFKA_CLIENT_ID")); v != "" {
			ch.Kafka.ClientID = v
		}
		if v := strings.TrimSpace(os.Getenv(acksEnv)); v != "" {
			ch.Kafka.RequiredAcks = strings.ToLower(v)
		}
		if v := strings.TrimSpace(os.Getenv("AIGW_KAFKA_COMPRESSION")); v != "" {
			ch.Kafka.Compression = strings.ToLower(v)
		}
		applyKafkaSecurityEnv(ch.Kafka)
		return
	}

	if v := strings.TrimSpace(os.Getenv(grpcAddrEnv)); v != "" {
		ch.GRPCAddress = v
	} else if cpHost != "" {
		port := strings.TrimSpace(os.Getenv(grpcPortEnv))
		if port == "" {
			port = defaultPort
		}
		ch.GRPCAddress = net.JoinHostPort(cpHost, port)
	}
}

func applyKafkaSecurityEnv(k *KafkaChannelConfig) {
	if k == nil {
		return
	}
	tlsEnabledEnv := strings.TrimSpace(os.Getenv("AIGW_KAFKA_TLS_ENABLED"))
	caFile := strings.TrimSpace(os.Getenv("AIGW_KAFKA_TLS_CA_FILE"))
	certFile := strings.TrimSpace(os.Getenv("AIGW_KAFKA_TLS_CERT_FILE"))
	keyFile := strings.TrimSpace(os.Getenv("AIGW_KAFKA_TLS_KEY_FILE"))
	skipVerify := strings.TrimSpace(os.Getenv("AIGW_KAFKA_TLS_INSECURE_SKIP_VERIFY"))
	if tlsEnabledEnv != "" || caFile != "" || certFile != "" || keyFile != "" || skipVerify != "" {
		if k.TLS == nil {
			k.TLS = &KafkaTLSConfig{}
		}
		if tlsEnabledEnv != "" {
			k.TLS.Enabled = strings.EqualFold(tlsEnabledEnv, "true") || tlsEnabledEnv == "1"
		} else if caFile != "" || certFile != "" || keyFile != "" {
			k.TLS.Enabled = true
		}
		if caFile != "" {
			k.TLS.CAFile = caFile
		}
		if certFile != "" {
			k.TLS.CertFile = certFile
		}
		if keyFile != "" {
			k.TLS.KeyFile = keyFile
		}
		if skipVerify != "" {
			k.TLS.InsecureSkipVerify = strings.EqualFold(skipVerify, "true") || skipVerify == "1"
		}
	}

	mech := strings.TrimSpace(os.Getenv("AIGW_KAFKA_SASL_MECHANISM"))
	userEnv := strings.TrimSpace(os.Getenv("AIGW_KAFKA_SASL_USERNAME_ENV"))
	passEnv := strings.TrimSpace(os.Getenv("AIGW_KAFKA_SASL_PASSWORD_ENV"))
	if mech != "" || userEnv != "" || passEnv != "" {
		if k.SASL == nil {
			k.SASL = &KafkaSASLConfig{}
		}
		if mech != "" {
			k.SASL.Mechanism = strings.ToUpper(mech)
		}
		if userEnv != "" {
			k.SASL.UsernameEnv = userEnv
		} else if k.SASL.UsernameEnv == "" {
			k.SASL.UsernameEnv = "AIGW_KAFKA_SASL_USERNAME"
		}
		if passEnv != "" {
			k.SASL.PasswordEnv = passEnv
		} else if k.SASL.PasswordEnv == "" {
			k.SASL.PasswordEnv = "AIGW_KAFKA_SASL_PASSWORD"
		}
	}
}

func splitCSVEnv(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func validateReportChannel(name string, ch *ReportChannelConfig, requireOutbox bool) error {
	if ch == nil {
		return nil
	}
	prefix := "ai_gateway.reporting." + name
	backend := ch.EffectiveBackend()
	hasGRPC := strings.TrimSpace(ch.GRPCAddress) != ""
	hasKafka := ch.Kafka != nil && len(ch.Kafka.Brokers) > 0
	if hasGRPC && hasKafka {
		return fmt.Errorf("%s: grpc_address and kafka.brokers cannot both be configured (single backend per channel)", prefix)
	}

	switch backend {
	case "grpc":
		if ch.GRPCAddress == "" {
			return fmt.Errorf("%s: grpc_address is required", prefix)
		}
		if !strings.HasPrefix(ch.GRPCAddress, "unix://") {
			if _, _, err := net.SplitHostPort(ch.GRPCAddress); err != nil {
				return fmt.Errorf("%s: invalid grpc_address %q: %w", prefix, ch.GRPCAddress, err)
			}
		}
		if ch.TLS != nil {
			if ch.Insecure {
				return fmt.Errorf("%s: tls and insecure cannot both be set", prefix)
			}
			if ch.TLS.CAFile == "" {
				return fmt.Errorf("%s.tls: ca_file is required", prefix)
			}
			if (ch.TLS.CertFile == "") != (ch.TLS.KeyFile == "") {
				return fmt.Errorf("%s.tls: cert_file and key_file must be set together", prefix)
			}
		} else if !ch.Insecure {
			return fmt.Errorf("%s: either tls or insecure: true is required", prefix)
		}
	case "kafka":
		if ch.Kafka == nil {
			return fmt.Errorf("%s: kafka configuration is required when backend=kafka", prefix)
		}
		if len(ch.Kafka.Brokers) == 0 {
			return fmt.Errorf("%s.kafka: at least one broker is required", prefix)
		}
		for i, b := range ch.Kafka.Brokers {
			if _, _, err := net.SplitHostPort(strings.TrimSpace(b)); err != nil {
				return fmt.Errorf("%s.kafka: brokers[%d] %q invalid: %w", prefix, i, b, err)
			}
		}
		if strings.TrimSpace(ch.Kafka.Topic) == "" {
			return fmt.Errorf("%s.kafka: topic is required", prefix)
		}
		switch strings.ToLower(strings.TrimSpace(ch.Kafka.RequiredAcks)) {
		case "", "all", "leader", "none":
		default:
			return fmt.Errorf("%s.kafka: unsupported required_acks %q (supported: all, leader, none)", prefix, ch.Kafka.RequiredAcks)
		}
		switch strings.ToLower(strings.TrimSpace(ch.Kafka.Compression)) {
		case "", "snappy", "lz4", "gzip", "none":
		default:
			return fmt.Errorf("%s.kafka: unsupported compression %q (supported: snappy, lz4, gzip, none)", prefix, ch.Kafka.Compression)
		}
		if ch.Kafka.TLS != nil && ch.Kafka.TLS.Enabled {
			if (ch.Kafka.TLS.CertFile == "") != (ch.Kafka.TLS.KeyFile == "") {
				return fmt.Errorf("%s.kafka.tls: cert_file and key_file must be set together", prefix)
			}
		}
		if ch.Kafka.SASL != nil && strings.TrimSpace(ch.Kafka.SASL.Mechanism) != "" {
			switch strings.ToUpper(strings.TrimSpace(ch.Kafka.SASL.Mechanism)) {
			case "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512":
			default:
				return fmt.Errorf("%s.kafka.sasl: unsupported mechanism %q", prefix, ch.Kafka.SASL.Mechanism)
			}
			if strings.TrimSpace(ch.Kafka.SASL.UsernameEnv) == "" || strings.TrimSpace(ch.Kafka.SASL.PasswordEnv) == "" {
				return fmt.Errorf("%s.kafka.sasl: username_env and password_env are required", prefix)
			}
		}
	default:
		return fmt.Errorf("%s: unsupported backend %q (supported: grpc, kafka)", prefix, ch.Backend)
	}

	if requireOutbox && strings.TrimSpace(ch.OutboxDir) == "" {
		return fmt.Errorf("%s: outbox_dir is required", prefix)
	}
	if ch.BatchSize < 0 || ch.FlushInterval < 0 || ch.RequestTimeout < 0 || ch.MaxOutboxBytes < 0 || ch.MaxQueueItems < 0 {
		return fmt.Errorf("%s: sizes and durations must be >= 0", prefix)
	}
	return nil
}
