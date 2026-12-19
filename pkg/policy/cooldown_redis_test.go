package policy

import (
	"testing"
	"time"

	"go-voy/pkg/aigw"
	"go-voy/pkg/config"
	"go-voy/pkg/policy/redistest"
	"go-voy/pkg/stats"
)

func TestRedisDistributedCooldownMultiReplicaPropagation(t *testing.T) {
	srv := redistest.New(t)
	redisCfg := &config.RedisConfig{
		Address: srv.Addr(),
	}

	engA, err := NewEngine(redisCfg, stats.NewRegistry())
	if err != nil {
		t.Fatalf("NewEngine A: %v", err)
	}
	defer engA.Close()

	engB, err := NewEngine(redisCfg, stats.NewRegistry())
	if err != nil {
		t.Fatalf("NewEngine B: %v", err)
	}
	defer engB.Close()

	cdA := aigw.NewCooldownTracker()
	cdA.SetDistributedStore(engA.DistributedCooldownStore())

	cdB := aigw.NewCooldownTracker()
	cdB.SetDistributedStore(engB.DistributedCooldownStore())

	// Initially neither replica sees cooldown
	if cdB.IsCooling(aigw.CooldownProviderCredential, "openai", "sds/key-1", "gpt-4o") {
		t.Fatalf("expected not cooling initially")
	}

	// Replica A receives 429 and marks cooldown
	cdA.Mark(aigw.CooldownProviderCredential, "openai", "sds/key-1", "gpt-4o", 250*time.Millisecond)

	// Replica B must immediately observe cooldown via Redis
	if !cdB.IsCooling(aigw.CooldownProviderCredential, "openai", "sds/key-1", "gpt-4o") {
		t.Fatalf("expected replica B to observe distributed cooldown from replica A")
	}

	// Wait for TTL expiry
	time.Sleep(320 * time.Millisecond)
	if cdB.IsCooling(aigw.CooldownProviderCredential, "openai", "sds/key-1", "gpt-4o") {
		t.Fatalf("expected distributed cooldown to expire")
	}
}
