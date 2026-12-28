package aigw

import (
	"testing"
	"time"

	"go-voy/pkg/config"
	"go-voy/pkg/cowmap"
)

func TestModelRoutingAndTargetSelection(t *testing.T) {
	route := &config.AIRouteConfig{
		ProviderPool:  "pool/default",
		UpstreamModel: "default-model",
		ModelRoutes: []config.ModelRoute{
			{Model: "gpt-4o", ProviderPool: "pool/openai"},
			{Model: "*", ProviderPool: "pool/fallback"},
		},
	}

	if got := ResolveRoutePool(route, "gpt-4o"); got != "pool/openai" {
		t.Fatalf("ResolveRoutePool(gpt-4o) = %q, want pool/openai", got)
	}
	if got := ResolveRoutePool(route, "llama-3"); got != "pool/fallback" {
		t.Fatalf("ResolveRoutePool(llama-3) = %q, want pool/fallback", got)
	}

	t1 := ProviderTarget{
		Name:             "k1",
		Cluster:          "c1",
		CredentialSecret: "cred/1",
		Weight:           2,
		Enabled:          true,
		Models: []ModelMapping{
			{RequestedModel: "gpt-4o", UpstreamModel: "gpt-4o-2024-08-06"},
			{RequestedModel: "*", UpstreamModel: "generic-upstream"},
		},
	}
	t2 := ProviderTarget{
		Name:             "k2",
		Cluster:          "c1",
		CredentialSecret: "cred/2",
		Weight:           1,
		Enabled:          true,
	}
	tDisabled := ProviderTarget{
		Name:             "k3",
		Cluster:          "c1",
		CredentialSecret: "cred/3",
		Weight:           10,
		Enabled:          false,
	}

	if got := ResolveUpstreamModel(t1, route, "gpt-4o"); got != "gpt-4o-2024-08-06" {
		t.Fatalf("ResolveUpstreamModel exact = %q", got)
	}
	if got := ResolveUpstreamModel(t1, route, "other"); got != "generic-upstream" {
		t.Fatalf("ResolveUpstreamModel wildcard = %q", got)
	}
	if got := ResolveUpstreamModel(t2, route, "gpt-4o"); got != "default-model" {
		t.Fatalf("ResolveUpstreamModel route fallback = %q", got)
	}

	snap := &RuntimeSnapshot{
		ProviderClusters: cowmap.FromMap(4, map[string]ProviderClusterInfo{
			"c1": {Cluster: "c1", Provider: "openai", BaseURL: "https://api.openai.com"},
		}),
	}
	pool := &ProviderPool{
		Name:      "pool/openai",
		Selection: SelectionWeightedRoundRobin,
		Targets:   []ProviderTarget{t1, t2, tDisabled},
		Cooldown: &CooldownConfig{
			Duration:    30 * time.Second,
			StatusCodes: []int{429},
			Scope:       CooldownProviderCredential,
		},
	}

	sel := NewPoolSelector()
	cooldown := NewCooldownTracker()
	now := time.Now()
	cooldown.now = func() time.Time { return now }

	counts := map[string]int{}
	for i := 0; i < 6; i++ {
		ordered := sel.OrderTargets(pool, snap, route, "gpt-4o", cooldown)
		if len(ordered) != 2 {
			t.Fatalf("ordered len = %d, want 2 (disabled excluded)", len(ordered))
		}
		counts[ordered[0].Name]++
	}
	if counts["k1"] != 4 || counts["k2"] != 2 {
		t.Fatalf("WRR distribution = %+v, want k1=4 k2=2", counts)
	}

	// Put k1 into 429 cooldown -> only k2 should be returned.
	cooldown.Mark(CooldownProviderCredential, "openai", "cred/1", "gpt-4o-2024-08-06", 10*time.Second)
	ordered := sel.OrderTargets(pool, snap, route, "gpt-4o", cooldown)
	if len(ordered) != 1 || ordered[0].Name != "k2" {
		t.Fatalf("expected only k2 when k1 cooling, got %+v", ordered)
	}

	// After cooldown expires, k1 returns.
	now = now.Add(11 * time.Second)
	ordered = sel.OrderTargets(pool, snap, route, "gpt-4o", cooldown)
	if len(ordered) != 2 {
		t.Fatalf("expected k1 recovered after cooldown, got %+v", ordered)
	}
}
