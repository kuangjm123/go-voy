package config

import (
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

func TestParseBootstrap(t *testing.T) {
	raw := []byte(`
node:
  id: test
admin:
  address: 127.0.0.1:9901
static_resources:
  clusters:
    - name: backend
      type: STATIC
      connect_timeout: 2s
      load_assignment:
        cluster_name: backend
        endpoints:
          - lb_endpoints:
              - endpoint:
                  address:
                    socket_address:
                      address: 127.0.0.1
                      port_value: 8080
  listeners:
    - name: ingress
      address: 127.0.0.1:10000
      filter_chains:
        - name: default
          filters:
            - name: envoy.filters.network.http_connection_manager
              typed_config:
                stat_prefix: ingress
`)
	cfg, err := Parse(raw)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg.StaticResources.Clusters[0].ConnectTimeout.Std() != 2*time.Second {
		t.Fatalf("duration not parsed: %v", cfg.StaticResources.Clusters[0].ConnectTimeout)
	}
	if cfg.StaticResources.Clusters[0].LBPolicy != "ROUND_ROBIN" {
		t.Fatalf("default lb policy not applied: %q", cfg.StaticResources.Clusters[0].LBPolicy)
	}
}

func TestParseRejectsDuplicateClusters(t *testing.T) {
	raw := []byte(`
static_resources:
  clusters:
    - name: backend
      type: STATIC
      load_assignment:
        endpoints:
          - lb_endpoints:
              - endpoint:
                  address:
                    socket_address: { address: 127.0.0.1, port_value: 8080 }
    - name: backend
      type: STATIC
      load_assignment:
        endpoints:
          - lb_endpoints:
              - endpoint:
                  address:
                    socket_address: { address: 127.0.0.1, port_value: 8080 }
  listeners:
    - name: ingress
      address: 127.0.0.1:10000
      filter_chains:
        - filters:
            - name: envoy.filters.network.tcp_proxy
`)
	if _, err := Parse(raw); err == nil {
		t.Fatal("expected duplicate cluster error")
	}
}

func TestDurationUnmarshal(t *testing.T) {
	var d Duration
	if err := d.UnmarshalYAML(scalarNode("250ms")); err != nil {
		t.Fatalf("UnmarshalYAML: %v", err)
	}
	if d.Std() != 250*time.Millisecond {
		t.Fatalf("duration = %v", d.Std())
	}
}

func scalarNode(value string) *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: value}
}

func TestParseIstioADSBootstrap(t *testing.T) {
	valid := []byte(`
node:
  id: govoy-01
  cluster: prod
admin:
  address: 127.0.0.1:9901
istio:
  ads:
    address: 127.0.0.1:18010
    insecure: true
    initial_fetch_timeout: 10s
    backoff_base: 500ms
    backoff_max: 5s
    required_types: [CDS, RDS]
static_resources:
  listeners:
    - name: ingress
      address: 127.0.0.1:10080
      filter_chains:
        - filters:
            - name: envoy.filters.network.http_connection_manager
              typed_config:
                stat_prefix: ingress
                rds:
                  route_config_name: ai_routes
                  ads: true
                http_filters:
                  - name: envoy.filters.http.router
`)
	cfg, err := Parse(valid)
	if err != nil {
		t.Fatalf("Parse valid ADS bootstrap: %v", err)
	}
	if cfg.Istio.ADS == nil || cfg.Istio.ADS.Address != "127.0.0.1:18010" || !cfg.Istio.ADS.Insecure {
		t.Fatalf("unexpected istio.ads: %+v", cfg.Istio.ADS)
	}

	// Reject neither tls nor insecure.
	noSecurity := []byte(`
node:
  id: govoy-01
  cluster: prod
istio:
  ads:
    address: 127.0.0.1:18010
static_resources:
  listeners:
    - name: ingress
      address: 127.0.0.1:10080
      filter_chains:
        - filters:
            - name: envoy.filters.network.http_connection_manager
`)
	if _, err := Parse(noSecurity); err == nil {
		t.Fatal("expected error when neither tls nor insecure is configured")
	}
}

func TestLoadExampleConfigs(t *testing.T) {
	for _, rel := range []string{"../../configs/bootstrap.yaml", "../../configs/ads-bootstrap.yaml", "../../configs/tcp-proxy.yaml", "../../configs/aigw-dev-bootstrap.yaml", "../../configs/docker-bootstrap.yaml", "../../configs/aigw-m2-bootstrap.yaml", "../../configs/aigw-m3-bootstrap.yaml", "../../configs/aigw-m4-bootstrap.yaml", "../../configs/aigw-m5-bootstrap.yaml", "../../configs/aigw-m6-bootstrap.yaml"} {
		if _, err := Load(rel); err != nil {
			t.Fatalf("Load(%s): %v", rel, err)
		}
	}
}

func TestBootstrapRedacted(t *testing.T) {
	cfg := &Bootstrap{
		Istio: IstioConfig{
			ADS: &ADSConfig{
				Address: "127.0.0.1:18010",
				TLS: &ADSTLSConfig{
					CAFile:   "/etc/govoy/ca.pem",
					CertFile: "/etc/govoy/cert.pem",
					KeyFile:  "/etc/govoy/key.pem",
				},
			},
		},
	}
	redacted := cfg.Redacted()
	if redacted.Istio.ADS.TLS.KeyFile != "[REDACTED]" {
		t.Fatalf("redacted KeyFile = %q, want [REDACTED]", redacted.Istio.ADS.TLS.KeyFile)
	}
	if cfg.Istio.ADS.TLS.KeyFile != "/etc/govoy/key.pem" {
		t.Fatalf("original KeyFile mutated: %q", cfg.Istio.ADS.TLS.KeyFile)
	}

	// Listener TLS key redaction & validation checks.
	cfgWithListener := &Bootstrap{
		StaticResources: StaticResources{
			Listeners: []Listener{
				{
					Name:    "tls_in",
					Address: "127.0.0.1:10443",
					TLS: &DownstreamTLSConfig{
						Enabled:  true,
						CertFile: "/etc/govoy/ingress.crt",
						KeyFile:  "/etc/govoy/ingress.key",
					},
				},
			},
		},
	}
	redListener := cfgWithListener.Redacted()
	if redListener.StaticResources.Listeners[0].TLS.KeyFile != "[REDACTED]" {
		t.Fatalf("redacted listener KeyFile = %q, want [REDACTED]", redListener.StaticResources.Listeners[0].TLS.KeyFile)
	}
	if cfgWithListener.StaticResources.Listeners[0].TLS.KeyFile != "/etc/govoy/ingress.key" {
		t.Fatalf("original listener KeyFile mutated")
	}
}

func TestParseDownstreamTLSValidation(t *testing.T) {
	badTLS := []byte(`
static_resources:
  listeners:
    - name: tls_in
      address: 127.0.0.1:10443
      tls:
        enabled: true
      filter_chains:
        - filters:
            - name: envoy.filters.network.http_connection_manager
`)
	if _, err := Parse(badTLS); err == nil {
		t.Fatal("expected error when tls.enabled without cert or secret")
	}

	sdsWithoutADS := []byte(`
static_resources:
  listeners:
    - name: tls_in
      address: 127.0.0.1:10443
      tls:
        enabled: true
        server_certificate_secret: sds/ingress-cert
      filter_chains:
        - filters:
            - name: envoy.filters.network.http_connection_manager
`)
	if _, err := Parse(sdsWithoutADS); err == nil {
		t.Fatal("expected error when listener SDS secret used without istio.ads")
	}
}

func TestApplyEnvOverrides(t *testing.T) {
	raw := []byte(`
node:
  id: static-node
  cluster: static-cluster
admin:
  address: 127.0.0.1:9901
istio:
  ads:
    address: 127.0.0.1:18010
    insecure: true
ai_gateway:
  policy_store:
    redis:
      address: 127.0.0.1:6379
  reporting:
    usage:
      grpc_address: 127.0.0.1:18011
      insecure: true
      outbox_dir: var/outbox/usage
    billing:
      grpc_address: 127.0.0.1:18012
      insecure: true
      outbox_dir: var/outbox/billing
static_resources:
  listeners:
    - name: ingress
      address: 0.0.0.0:10080
      filter_chains:
        - filters:
            - name: envoy.filters.network.http_connection_manager
              typed_config:
                stat_prefix: ingress
                rds:
                  route_config_name: ai_routes
                  ads: true
`)
	t.Setenv("POD_NAME", "govoy-pod-abc")
	t.Setenv("AIGW_NODE_CLUSTER", "prod-cluster")
	t.Setenv("AIGW_CONTROL_PLANE_HOST", "aigw-control-plane.aigw-system.svc.cluster.local")
	t.Setenv("AIGW_CONTROL_PLANE_PORT", "18010")
	t.Setenv("AIGW_REDIS_ADDRESS", "aigw-redis.aigw-system.svc.cluster.local:6379")

	cfg, err := Parse(raw)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg.Node.ID != "govoy-pod-abc" {
		t.Fatalf("node.id = %q, want govoy-pod-abc", cfg.Node.ID)
	}
	if cfg.Node.Cluster != "prod-cluster" {
		t.Fatalf("node.cluster = %q, want prod-cluster", cfg.Node.Cluster)
	}
	wantADS := "aigw-control-plane.aigw-system.svc.cluster.local:18010"
	if cfg.Istio.ADS.Address != wantADS {
		t.Fatalf("ads.address = %q, want %q", cfg.Istio.ADS.Address, wantADS)
	}
	if cfg.AIGateway.PolicyStore.Redis.Address != "aigw-redis.aigw-system.svc.cluster.local:6379" {
		t.Fatalf("redis.address = %q", cfg.AIGateway.PolicyStore.Redis.Address)
	}
	if cfg.AIGateway.Reporting.Usage.GRPCAddress != "aigw-control-plane.aigw-system.svc.cluster.local:18011" {
		t.Fatalf("usage.grpc_address = %q", cfg.AIGateway.Reporting.Usage.GRPCAddress)
	}
	if cfg.AIGateway.Reporting.Billing.GRPCAddress != "aigw-control-plane.aigw-system.svc.cluster.local:18012" {
		t.Fatalf("billing.grpc_address = %q", cfg.AIGateway.Reporting.Billing.GRPCAddress)
	}
}

func TestValidateRedisReceiptTTLBounds(t *testing.T) {
	base := func(extra string) []byte {
		return []byte(`
node:
  id: test-node
admin:
  address: 127.0.0.1:9901
ai_gateway:
  policy_store:
    redis:
      address: 127.0.0.1:6379
` + extra + `
static_resources:
  clusters:
    - name: backend
      type: STATIC
      connect_timeout: 2s
      load_assignment:
        cluster_name: backend
        endpoints:
          - lb_endpoints:
              - endpoint:
                  address:
                    socket_address:
                      address: 127.0.0.1
                      port_value: 8080
  listeners:
    - name: ingress
      address: 127.0.0.1:10080
      filter_chains:
        - filters:
            - name: envoy.filters.network.http_connection_manager
              typed_config:
                stat_prefix: ingress
                route_config:
                  name: main
                  virtual_hosts:
                    - name: all
                      domains: ["*"]
                      routes:
                        - name: default
                          match: { prefix: "/" }
                          route: { cluster: backend }
                http_filters:
                  - name: envoy.filters.http.router
`)
	}

	if cfg, err := Parse(base("      receipt_ttl: 1h\n      terminal_receipt_ttl: 60s\n")); err != nil {
		t.Fatalf("valid receipt TTLs failed: %v", err)
	} else if cfg.AIGateway.PolicyStore.Redis.ReceiptTTL.Std() != time.Hour || cfg.AIGateway.PolicyStore.Redis.TerminalReceiptTTL.Std() != time.Minute {
		t.Fatalf("parsed TTLs = %v / %v", cfg.AIGateway.PolicyStore.Redis.ReceiptTTL.Std(), cfg.AIGateway.PolicyStore.Redis.TerminalReceiptTTL.Std())
	}

	badCases := []struct {
		name  string
		extra string
	}{
		{"negative_receipt_ttl", "      receipt_ttl: -1m\n"},
		{"receipt_ttl_below_60s", "      receipt_ttl: 30s\n"},
		{"receipt_ttl_subsecond", "      receipt_ttl: 500ms\n"},
		{"negative_terminal_ttl", "      terminal_receipt_ttl: -5s\n"},
		{"terminal_ttl_below_10s", "      terminal_receipt_ttl: 5s\n"},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Parse(base(tc.extra)); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}
}
