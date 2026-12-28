package aigw

import (
	"testing"
	"time"

	"go-voy/pkg/config"
	"go-voy/pkg/cowmap"
)

func TestAttemptPlannerBudgetAndTriggers(t *testing.T) {
	snap := &RuntimeSnapshot{
		ProviderClusters: cowmap.FromMap(4, map[string]ProviderClusterInfo{
			"c_openai": {Cluster: "c_openai", Provider: "openai", BaseURL: "https://api.openai.com"},
			"c_vllm":   {Cluster: "c_vllm", Provider: "vllm", BaseURL: "https://vllm.internal"},
		}),
		Pools: cowmap.FromMap(4, map[string]*ProviderPool{
			"pool/openai": {
				Name:      "pool/openai",
				Selection: SelectionWeightedRoundRobin,
				Targets: []ProviderTarget{
					{Name: "k1", Cluster: "c_openai", CredentialSecret: "cred/1", Weight: 1, Enabled: true},
					{Name: "k2", Cluster: "c_openai", CredentialSecret: "cred/2", Weight: 1, Enabled: true},
				},
			},
			"pool/backup": {
				Name:      "pool/backup",
				Selection: SelectionWeightedRoundRobin,
				Targets: []ProviderTarget{
					{Name: "v1", Cluster: "c_vllm", CredentialSecret: "cred/v1", Weight: 1, Enabled: true},
					{Name: "v2", Cluster: "c_vllm", CredentialSecret: "cred/v2", Weight: 1, Enabled: true},
				},
			},
		}),
	}

	fb := &FallbackPolicy{
		Name:                    "fallback/main",
		Triggers:                []FallbackTrigger{TriggerRateLimited, TriggerServerError},
		TargetRefs:              []string{"pool/backup/target/v2", "pool/backup"},
		MaxAttempts:             3,
		TotalTimeout:            10 * time.Second,
		PerTryTimeout:           4 * time.Second,
		RespectRetryAfter:       true,
		MaxRetryAfter:           2 * time.Second,
		AllowRetryNonIdempotent: true,
	}

	plan, err := BuildAttemptPlan(snap, NewPoolSelector(), NewCooldownTracker(), &config.AIRouteConfig{}, "gpt-4o", "pool/openai", fb)
	if err != nil {
		t.Fatalf("BuildAttemptPlan: %v", err)
	}
	if len(plan) != 3 {
		t.Fatalf("plan len = %d, want 3 (bounded by max_attempts)", len(plan))
	}
	if plan[0].Cluster != "c_openai" || plan[1].Cluster != "c_openai" || plan[2].Target != "v2" {
		t.Fatalf("unexpected plan order: %+v", plan)
	}

	// Without fallback policy, max_attempts defaults to 1.
	plan1, err := BuildAttemptPlan(snap, NewPoolSelector(), NewCooldownTracker(), &config.AIRouteConfig{}, "gpt-4o", "pool/openai", nil)
	if err != nil || len(plan1) != 1 {
		t.Fatalf("expected single-attempt plan without fallback policy, got len=%d err=%v", len(plan1), err)
	}
}
