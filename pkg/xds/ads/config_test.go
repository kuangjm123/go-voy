package ads

import (
	"strings"
	"testing"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	"google.golang.org/protobuf/proto"

	"go-voy/pkg/xds"
)

// nopApplier is a stand-in for the coordinator, which arrives in a later M1
// stage. The contract tests only need the interface to be satisfied.
type nopApplier struct{}

func (nopApplier) Apply(xds.TypeURL, string, []Resource) error { return nil }

func validConfig() Config {
	return Config{
		Node:    &corev3.Node{Id: "govoy-node-01", Cluster: "ai-gateway-prod"},
		Address: "aigw-control-plane:18010",
		Subs: []Subscription{
			{TypeURL: xds.ClusterType, Required: true},
			{TypeURL: xds.RouteType, Names: []string{"ai_routes"}, Required: true},
		},
		Applier:  nopApplier{},
		Factory:  func(xds.TypeURL) proto.Message { return nil },
		Required: []xds.TypeURL{xds.ClusterType, xds.RouteType},
	}
}

func TestConfigValidateAccepts(t *testing.T) {
	cfg := validConfig()
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() = %v, want nil", err)
	}
}

func TestConfigValidateErrors(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*Config)
		want   string
	}{
		{
			name:   "missing node",
			mutate: func(c *Config) { c.Node = nil },
			want:   "node is required",
		},
		{
			name:   "node without id",
			mutate: func(c *Config) { c.Node = &corev3.Node{Cluster: "ai-gateway-prod"} },
			want:   "node.id and node.cluster are required",
		},
		{
			name:   "missing address",
			mutate: func(c *Config) { c.Address = "" },
			want:   "address is required",
		},
		{
			name:   "address without port",
			mutate: func(c *Config) { c.Address = "aigw-control-plane" },
			want:   `invalid address "aigw-control-plane"`,
		},
		{
			name:   "no subscriptions",
			mutate: func(c *Config) { c.Subs = nil },
			want:   "at least one subscription",
		},
		{
			name: "duplicate subscription type",
			mutate: func(c *Config) {
				c.Subs = append(c.Subs, Subscription{TypeURL: xds.ClusterType})
			},
			want: `duplicate subscription for "type.googleapis.com/envoy.config.cluster.v3.Cluster"`,
		},
		{
			name:   "required type without subscription",
			mutate: func(c *Config) { c.Required = append(c.Required, xds.SecretType) },
			want:   `has no subscription`,
		},
		{
			name:   "missing applier",
			mutate: func(c *Config) { c.Applier = nil },
			want:   "applier is required",
		},
		{
			name:   "missing factory",
			mutate: func(c *Config) { c.Factory = nil },
			want:   "factory is required",
		},
		{
			name: "backoff without max",
			mutate: func(c *Config) {
				c.BackoffBase = time.Second
				c.BackoffMax = 0
			},
			want: "backoff base and max must be set together",
		},
		{
			name: "backoff max below base",
			mutate: func(c *Config) {
				c.BackoffBase = 30 * time.Second
				c.BackoffMax = time.Second
			},
			want: "backoff max",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validConfig()
			cfg.ApplyDefaults()
			tc.mutate(&cfg)
			err := cfg.Validate()
			if err == nil {
				t.Fatalf("Validate() = nil, want error containing %q", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate() = %v, want error containing %q", err, tc.want)
			}
		})
	}
}

func TestConfigApplyDefaults(t *testing.T) {
	cfg := validConfig()
	cfg.ApplyDefaults()
	if cfg.InitialFetchTimeout != DefaultInitialFetchTimeout {
		t.Errorf("InitialFetchTimeout = %s, want %s", cfg.InitialFetchTimeout, DefaultInitialFetchTimeout)
	}
	if cfg.InboxSize != DefaultInboxSize {
		t.Errorf("InboxSize = %d, want %d", cfg.InboxSize, DefaultInboxSize)
	}
	if cfg.BackoffBase != DefaultBackoffBase {
		t.Errorf("BackoffBase = %s, want %s", cfg.BackoffBase, DefaultBackoffBase)
	}
	if cfg.BackoffMax != DefaultBackoffMax {
		t.Errorf("BackoffMax = %s, want %s", cfg.BackoffMax, DefaultBackoffMax)
	}
}
