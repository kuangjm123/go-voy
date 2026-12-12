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

	// Reject invalid required_types.
	badRequired := []byte(`
node:
  id: govoy-01
  cluster: prod
istio:
  ads:
    address: 127.0.0.1:18010
    insecure: true
    required_types: [UNKNOWN]
static_resources:
  listeners:
    - name: ingress
      address: 127.0.0.1:10080
      filter_chains:
        - filters:
            - name: envoy.filters.network.http_connection_manager
`)
	if _, err := Parse(badRequired); err == nil {
		t.Fatal("expected error for unsupported required_types")
	}
}

func TestLoadExampleConfigs(t *testing.T) {
	for _, rel := range []string{"../../configs/bootstrap.yaml", "../../configs/ads-bootstrap.yaml", "../../configs/tcp-proxy.yaml", "../../configs/aigw-m2-bootstrap.yaml", "../../configs/aigw-m3-bootstrap.yaml", "../../configs/aigw-m4-bootstrap.yaml", "../../configs/aigw-m5-bootstrap.yaml"} {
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
}
