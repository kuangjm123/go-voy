package ads

import (
	"testing"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"

	"go-voy/pkg/xds"
)

type noopApplier struct{}

func (noopApplier) ApplyDelta(string, []DeltaResource, []string) []xds.Diagnostic { return nil }

func TestConfigApplyDefaultsAndValidate(t *testing.T) {
	cfg := Config{
		Node:    &corev3.Node{Id: "gw-1", Cluster: "prod"},
		Address: "127.0.0.1:18000",
		Applier: noopApplier{},
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	if cfg.BackoffBase != DefaultBackoffBase || cfg.BackoffMax != DefaultBackoffMax {
		t.Fatalf("unexpected backoff defaults: base=%s max=%s", cfg.BackoffBase, cfg.BackoffMax)
	}
	if cfg.MaxRecvMsgSize != DefaultMaxRecvMsgSize {
		t.Fatalf("MaxRecvMsgSize = %d, want %d", cfg.MaxRecvMsgSize, DefaultMaxRecvMsgSize)
	}

	// Missing node ID must fail.
	bad := cfg
	bad.Node = &corev3.Node{Cluster: "prod"}
	if err := bad.Validate(); err == nil {
		t.Fatal("expected error for missing node.id")
	}

	// BackoffMax < BackoffBase must fail.
	bad2 := cfg
	bad2.BackoffBase = 5 * time.Second
	bad2.BackoffMax = 1 * time.Second
	if err := bad2.Validate(); err == nil {
		t.Fatal("expected error for backoff max < base")
	}
}
