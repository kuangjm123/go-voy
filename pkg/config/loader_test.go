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
