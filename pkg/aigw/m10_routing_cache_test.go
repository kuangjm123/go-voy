package aigw

import (
	"context"
	"strings"
	"testing"
	"time"

	"go-voy/pkg/cowmap"
	"go-voy/pkg/stats"
)

func TestAdaptiveEWMASelectionPrefersFastHealthyTarget(t *testing.T) {
	tracker := NewAdaptiveTracker(0.5)
	selector := NewPoolSelector()
	selector.SetAdaptiveTracker(tracker)

	snap := &RuntimeSnapshot{
		ProviderClusters: cowmap.FromMap(4, map[string]ProviderClusterInfo{
			"c-slow": {Cluster: "c-slow", Provider: "openai", BaseURL: "https://a.example", APIStyle: "OPENAI_CHAT", SupportsStreaming: true},
			"c-fast": {Cluster: "c-fast", Provider: "azure", BaseURL: "https://b.example", APIStyle: "OPENAI_CHAT", SupportsStreaming: true},
			"c-err":  {Cluster: "c-err", Provider: "bedrock", BaseURL: "https://c.example", APIStyle: "OPENAI_CHAT", SupportsStreaming: true},
		}),
	}
	pool := &ProviderPool{
		Name:      "chat-pool",
		Selection: SelectionAdaptiveEWMA,
		Targets: []ProviderTarget{
			{Name: "slow-target", Cluster: "c-slow", Weight: 100, Enabled: true},
			{Name: "fast-target", Cluster: "c-fast", Weight: 10, Enabled: true},
			{Name: "err-target", Cluster: "c-err", Weight: 50, Enabled: true},
		},
	}

	// Record observations: slow=900ms ok, fast=60ms ok, err=80ms but 100% errors (penalized 6x => 480ms)
	for i := 0; i < 5; i++ {
		tracker.Record("chat-pool", "slow-target", "gpt-4o", 900*time.Millisecond, false)
		tracker.Record("chat-pool", "fast-target", "gpt-4o", 60*time.Millisecond, false)
		tracker.Record("chat-pool", "err-target", "gpt-4o", 80*time.Millisecond, true)
	}

	ordered := selector.OrderTargets(pool, snap, nil, "gpt-4o", nil)
	if len(ordered) != 3 {
		t.Fatalf("expected 3 targets, got %d", len(ordered))
	}
	if ordered[0].Name != "fast-target" {
		t.Fatalf("expected fast-target first, got %s", ordered[0].Name)
	}
	if ordered[1].Name != "err-target" || ordered[2].Name != "slow-target" {
		t.Fatalf("expected err-target then slow-target, got %s, %s", ordered[1].Name, ordered[2].Name)
	}
}

type stubEmbedder struct{}

func (stubEmbedder) Embed(_ context.Context, text string) ([]float32, error) {
	// Deterministic bag-of-keywords embedding for testing semantic similarity.
	l := strings.ToLower(text)
	v := []float32{0.01, 0.01, 0.01}
	if strings.Contains(l, "capital") || strings.Contains(l, "france") || strings.Contains(l, "paris") {
		v[0] = 1.0
	}
	if strings.Contains(l, "weather") || strings.Contains(l, "rain") {
		v[1] = 1.0
	}
	if strings.Contains(l, "quantum") {
		v[2] = 1.0
	}
	return v, nil
}

func TestTwoTierResponseCacheExactSemanticAndTenantIsolation(t *testing.T) {
	reg := stats.NewRegistry()
	cache := NewResponseCache(ResponseCacheConfig{
		MaxExactEntries:     16,
		TTL:                 5 * time.Minute,
		Embedder:            stubEmbedder{},
		SimilarityThreshold: 0.95,
		Registry:            reg,
	})
	ctx := context.Background()

	req1 := []byte(`{"model":"gpt-4o","temperature":0,"messages":[{"role":"user","content":"What is the capital of France?"}]}`)
	resp1 := []byte(`{"choices":[{"message":{"content":"Paris"}}]}`)

	if _, hit := cache.Lookup(ctx, "team_a", "openai_chat", "gpt-4o", req1); hit {
		t.Fatalf("expected initial miss")
	}
	cache.Store(ctx, "team_a", "openai_chat", "gpt-4o", req1, resp1, 42)

	// 1. Exact cache hit for same team & protocol
	h, ok := cache.Lookup(ctx, "team_a", "openai_chat", "gpt-4o", req1)
	if !ok || h.Tier != CacheTierExact || string(h.Response) != string(resp1) {
		t.Fatalf("expected exact cache hit, got ok=%v hit=%+v", ok, h)
	}

	// 2. Semantic cache hit for paraphrased prompt in same team & protocol
	reqParaphrase := []byte(`{"model":"gpt-4o","temperature":0,"messages":[{"role":"user","content":"Tell me France's capital city"}]}`)
	h2, ok2 := cache.Lookup(ctx, "team_a", "openai_chat", "gpt-4o", reqParaphrase)
	if !ok2 || h2.Tier != CacheTierSemantic || string(h2.Response) != string(resp1) {
		t.Fatalf("expected semantic cache hit, got ok=%v hit=%+v", ok2, h2)
	}

	// 3. Strict tenant & protocol isolation: team_b or anthropic protocol MUST NOT hit!
	if h3, ok3 := cache.Lookup(ctx, "team_b", "openai_chat", "gpt-4o", req1); ok3 {
		t.Fatalf("cross-tenant cache leak! team_b got %+v", h3)
	}
	if hProto, okProto := cache.Lookup(ctx, "team_a", "anthropic_messages", "gpt-4o", req1); okProto {
		t.Fatalf("cross-protocol cache leak! got %+v", hProto)
	}

	// 4. Non-zero temperature bypasses cache by default
	reqWarm := []byte(`{"model":"gpt-4o","temperature":0.7,"messages":[{"role":"user","content":"What is the capital of France?"}]}`)
	if _, ok4 := cache.Lookup(ctx, "team_a", "openai_chat", "gpt-4o", reqWarm); ok4 {
		t.Fatalf("expected non-zero temperature to bypass cache")
	}

	// 5. Verify Prometheus metrics
	if got := reg.Scope("aigw.").Counter("cache_hit_total.exact").Value(); got != 1 {
		t.Fatalf("expected 1 exact hit metric, got %d", got)
	}
	if got := reg.Scope("aigw.").Counter("cache_hit_total.semantic").Value(); got != 1 {
		t.Fatalf("expected 1 semantic hit metric, got %d", got)
	}
	if got := reg.Scope("aigw.").Counter("cache_saved_tokens_total").Value(); got != 84 {
		t.Fatalf("expected 84 saved tokens, got %d", got)
	}
}
