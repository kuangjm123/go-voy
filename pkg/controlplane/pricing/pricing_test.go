package pricing

import (
	"context"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func almostEqual(a, b, eps float64) bool {
	return math.Abs(a-b) <= eps
}

func ptrF(v float64) *float64 { return &v }

// 1. Usage normalization across all 4 protocols (Section 10.1)
func TestNormalizeUsageAllProtocols(t *testing.T) {
	// OpenAI Chat: prompt_tokens=1000, cached_tokens=800 -> Input=200, CacheRead=800 (no double billing)
	u, served, ok := NormalizeOpenAIChatUsage([]byte(`{
		"model": "gpt-4o-2024-08-06",
		"usage": {
			"prompt_tokens": 1000,
			"completion_tokens": 150,
			"prompt_tokens_details": {"cached_tokens": 800}
		}
	}`))
	if !ok || served != "gpt-4o-2024-08-06" {
		t.Fatalf("expected ok & served model, got ok=%v served=%q", ok, served)
	}
	if u.Input != 200 || u.CacheRead != 800 || u.Output != 150 {
		t.Fatalf("OpenAI Chat normalization mismatch: %+v", u)
	}

	// OpenAI Chat passing through Anthropic fields where prompt_tokens < cache_read:
	// prompt_tokens=200, cache_read_input_tokens=800 -> Input=200, CacheRead=800 (must NOT clamp to 0)
	u2, _, ok := NormalizeOpenAIChatUsage([]byte(`{
		"usage": {
			"prompt_tokens": 200,
			"completion_tokens": 50,
			"cache_read_input_tokens": 800
		}
	}`))
	if !ok || u2.Input != 200 || u2.CacheRead != 800 {
		t.Fatalf("OpenAI Anthropic-relay guard failed: %+v", u2)
	}

	// DeepSeek prompt_cache_hit_tokens
	uDS, _, ok := NormalizeOpenAIChatUsage([]byte(`{
		"usage": {
			"prompt_tokens": 1000,
			"completion_tokens": 200,
			"prompt_cache_hit_tokens": 600
		}
	}`))
	if !ok || uDS.Input != 400 || uDS.CacheRead != 600 || uDS.Output != 200 {
		t.Fatalf("DeepSeek normalization failed: %+v", uDS)
	}

	// OpenAI Responses API
	uResp, _, ok := NormalizeOpenAIResponsesUsage([]byte(`{
		"response": {
			"model": "gpt-5",
			"usage": {
				"input_tokens": 1200,
				"output_tokens": 300,
				"input_tokens_details": {"cached_tokens": 500, "cache_write_tokens": 200}
			}
		}
	}`))
	if !ok || uResp.Input != 500 || uResp.CacheRead != 500 || uResp.CacheWrite != 200 || uResp.Output != 300 {
		t.Fatalf("OpenAI Responses normalization failed: %+v", uResp)
	}

	// Gemini: prompt=1000, cached=400, candidates=100, thoughts=300 -> Input=600, CacheRead=400, Output=400
	uGem, gemModel, ok := NormalizeGeminiUsage([]byte(`{
		"modelVersion": "gemini-2.5-pro",
		"usageMetadata": {
			"promptTokenCount": 1000,
			"cachedContentTokenCount": 400,
			"candidatesTokenCount": 100,
			"thoughtsTokenCount": 300
		}
	}`))
	if !ok || gemModel != "gemini-2.5-pro" || uGem.Input != 600 || uGem.CacheRead != 400 || uGem.Output != 400 {
		t.Fatalf("Gemini normalization failed: %+v model=%q", uGem, gemModel)
	}

	// Anthropic: ephemeral_5m + ephemeral_1h split & 1.25x vs 2x cost calculation
	uAnth, anthModel, ok := NormalizeAnthropicUsage([]byte(`{
		"model": "claude-sonnet-4-5",
		"usage": {
			"input_tokens": 1000,
			"output_tokens": 500,
			"cache_read_input_tokens": 2000,
			"cache_creation_input_tokens": 3000,
			"cache_creation": {
				"ephemeral_5m_input_tokens": 1000,
				"ephemeral_1h_input_tokens": 2000
			}
		}
	}`))
	if !ok || anthModel != "claude-sonnet-4-5" || uAnth.Input != 1000 || uAnth.CacheRead != 2000 || uAnth.CacheWrite != 3000 || uAnth.CacheWrite1h != 2000 {
		t.Fatalf("Anthropic normalization failed: %+v", uAnth)
	}

	// Claude Sonnet 4.5: Input=$3, Output=$15, CacheRead=$0.3, CacheWrite(5m)=$3.75, auto CacheWrite1h=2*Input=$6.0
	eng := NewEngine(nil)
	tariff, cost := eng.ComputeCost(ResolveRequest{Provider: "anthropic", Model: "claude-sonnet-4-5"}, uAnth)
	if !tariff.Found {
		t.Fatalf("expected claude-sonnet-4-5 tariff from bundled snapshot")
	}
	// Expected USD = (1000*3 + 500*15 + 2000*0.3 + 1000*3.75 + 2000*6.0) / 1_000_000 = 26850 / 1_000_000 = 0.02685
	if !almostEqual(cost.CostUSD, 0.02685, 1e-9) || cost.CostMicros != 26850 {
		t.Fatalf("Anthropic 5m+1h cost mismatch: got usd=%.8f micros=%d, want 0.02685 / 26850", cost.CostUSD, cost.CostMicros)
	}
}

// 2. Context length tiers: boundary (== above) stays base; (> above) switches entire request (Section 10.2)
func TestContextTierBoundary(t *testing.T) {
	p := Price{
		Input:      3.0,
		Output:     15.0,
		CacheRead:  0.3,
		CacheWrite: 3.75,
		Tiers: []Tier{
			{Above: 200_000, Input: 6.0, Output: 22.5, CacheRead: 0.6, CacheWrite: 7.5},
		},
	}

	// Exactly 200,000 total prompt tokens -> stays on base rate
	cEq := CostSplit(p, NormalizedUsage{Input: 100_000, CacheRead: 100_000, Output: 1000}, nil, time.Time{})
	wantEq := (100_000*3.0 + 100_000*0.3 + 1000*15.0) / 1_000_000.0
	if cEq.TierApplied != 0 || !almostEqual(cEq.CostUSD, wantEq, 1e-9) {
		t.Fatalf("boundary == above should use base tier: got %+v want %.8f", cEq, wantEq)
	}

	// 200,001 total prompt tokens -> ENTIRE request switches to >200k tier
	cOver := CostSplit(p, NormalizedUsage{Input: 100_001, CacheRead: 100_000, Output: 1000}, nil, time.Time{})
	wantOver := (100_001*6.0 + 100_000*0.6 + 1000*22.5) / 1_000_000.0
	if cOver.TierApplied != 200_000 || !almostEqual(cOver.CostUSD, wantOver, 1e-9) {
		t.Fatalf("boundary > above should switch entire request to tier: got %+v want %.8f", cOver, wantOver)
	}
}

// 3. Name normalization, canonical lookup, conflict refusal & maker fallback (Section 10.3)
func TestModelNameMatchingAndCanonConflict(t *testing.T) {
	eng := NewEngine(nil)

	// openai/GPT-5 -> matches openai/gpt-5 via bare lowercase
	t1 := eng.Resolve(ResolveRequest{Provider: "openai", Model: "openai/GPT-5"})
	if !t1.Found || t1.Price.Input != 1.25 {
		t.Fatalf("expected openai/GPT-5 -> $1.25 input, got %+v", t1)
	}

	// us.anthropic.claude-opus-4.6 -> strips region + dots-to-dashes -> claude-opus-4-6 ($5 input)
	t2 := eng.Resolve(ResolveRequest{Provider: "my-bedrock-relay", Model: "us.anthropic.claude-opus-4.6"})
	if !t2.Found || t2.Source != "maker_fallback" || t2.Price.Input != 5.0 {
		t.Fatalf("expected us.anthropic.claude-opus-4.6 maker fallback $5.0, got %+v", t2)
	}

	// deepseek-v4.1-flash-1017 -> matches deepseek-flash via canonical_model_id "deepseek/deepseek-v4.1-flash" + date strip
	t3 := eng.Resolve(ResolveRequest{Provider: "deepseek", Model: "deepseek-v4.1-flash-1017"})
	if !t3.Found || t3.Price.Input != 0.1 {
		t.Fatalf("expected deepseek-v4.1-flash-1017 canonical match $0.1, got %+v", t3)
	}

	// Effort/thinking & @context stripping
	t4 := eng.Resolve(ResolveRequest{Provider: "anthropic", Model: "claude-opus-4-6:thinking"})
	if !t4.Found || t4.Price.Input != 5.0 {
		t.Fatalf("expected claude-opus-4-6:thinking -> $5.0, got %+v", t4)
	}

	// Canonical price conflict must NOT guess (set to nil)
	conflictJSON := []byte(`{
		"acme": {
			"id": "acme",
			"models": {
				"acme-fast": {"id": "acme-fast", "canonical_model_id": "acme/acme-v1", "cost": {"input": 1.0, "output": 2.0}},
				"acme-pro":  {"id": "acme-pro",  "canonical_model_id": "acme/acme-v1", "cost": {"input": 5.0, "output": 10.0}}
			}
		}
	}`)
	snap, err := buildSnapshot(conflictJSON, 1)
	if err != nil {
		t.Fatalf("buildSnapshot: %v", err)
	}
	if _, _, ok := snap.pricedBy([]string{"acme"}, "acme-v1", nil); ok {
		t.Fatalf("expected canonical price conflict to refuse guessing, but got match")
	}
}

// 4. Priority, PriceRate vs User Override, served vs model, overnight RateWindow & Peak (Section 10.4)
func TestPriorityMultipliersServedAndOvernightWindow(t *testing.T) {
	eng := NewEngine(nil)
	err := eng.SetOverrides(OverridesConfig{
		ModelPrices: map[string]ExplicitPrice{
			"relay/custom-a": {Input: ptrF(4.0), Output: ptrF(8.0), CacheRead: ptrF(0.4), CacheWrite: ptrF(0.0)},
		},
		Providers: map[string]ProviderPricingConfig{
			"relay": {
				PriceRate: 0.5, // 50% discount on catalog prices, MUST NOT affect user custom price
				RateWindows: []RateWindow{
					// Monday 23:00 -> Tuesday 02:00 overnight 2.0x window
					{Days: []int{int(time.Monday)}, Start: "23:00", End: "02:00", Rate: 2.0},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("SetOverrides: %v", err)
	}

	// Tuesday 01:00 local time falls inside Monday's 23:00-02:00 overnight window!
	tue0100 := time.Date(2026, 12, 22, 1, 0, 0, 0, time.Local) // 2026-12-22 is Tuesday
	if tue0100.Weekday() != time.Tuesday {
		t.Fatalf("test date sanity check failed: %v is %v", tue0100, tue0100.Weekday())
	}
	tue1000 := time.Date(2026, 12, 22, 10, 0, 0, 0, time.Local)

	// User custom price: unaffected by PriceRate (0.5), affected by RateWindow (2.0 at Tue 01:00 -> 4.0*2 = 8.0)
	resCustomOff := eng.Resolve(ResolveRequest{Provider: "relay", Model: "custom-a", OccurredAt: tue1000})
	if !resCustomOff.Found || !almostEqual(resCustomOff.Price.Input, 4.0, 1e-9) {
		t.Fatalf("custom price off-window should be 4.0 (no 0.5x PriceRate), got %+v", resCustomOff)
	}
	resCustomOn := eng.Resolve(ResolveRequest{Provider: "relay", Model: "custom-a", OccurredAt: tue0100})
	if !resCustomOn.Found || !almostEqual(resCustomOn.Price.Input, 8.0, 1e-9) {
		t.Fatalf("custom price inside overnight window should be 8.0 (4.0 * 2.0), got %+v", resCustomOn)
	}

	// Catalog price via relay: affected by BOTH PriceRate (0.5) AND RateWindow (2.0) -> gpt-4o $2.5 * 0.5 = $1.25 off-window, $2.50 on-window
	resCatOff := eng.Resolve(ResolveRequest{Provider: "relay", Model: "gpt-4o", OccurredAt: tue1000})
	if !resCatOff.Found || !almostEqual(resCatOff.Price.Input, 1.25, 1e-9) {
		t.Fatalf("catalog price with 0.5x PriceRate should be 1.25, got %+v", resCatOff)
	}
	resCatOn := eng.Resolve(ResolveRequest{Provider: "relay", Model: "gpt-4o", OccurredAt: tue0100})
	if !resCatOn.Found || !almostEqual(resCatOn.Price.Input, 2.5, 1e-9) {
		t.Fatalf("catalog price with 0.5x PriceRate + 2.0x window should be 2.5, got %+v", resCatOn)
	}

	// Served != Model: bills by served ("gpt-4o-mini" $0.15 * 0.5 = $0.075) unless user overrode requested model ("custom-a")
	resServed := eng.Resolve(ResolveRequest{Provider: "relay", Model: "gpt-4o", Served: "gpt-4o-mini", OccurredAt: tue1000})
	if !resServed.Found || !almostEqual(resServed.Price.Input, 0.075, 1e-9) {
		t.Fatalf("expected served model gpt-4o-mini price 0.075, got %+v", resServed)
	}
	resServedUserOverride := eng.Resolve(ResolveRequest{Provider: "relay", Model: "custom-a", Served: "gpt-4o-mini", OccurredAt: tue1000})
	if !resServedUserOverride.Found || !almostEqual(resServedUserOverride.Price.Input, 4.0, 1e-9) {
		t.Fatalf("user override on requested model must beat served model, got %+v", resServedUserOverride)
	}

	// DeepSeek Peak Pricing: Mon-Fri UTC 02:00 (not CN holiday) -> 2x; CN holiday 2026-10-01 UTC 02:00 -> 1x
	peakTime := time.Date(2026, 12, 22, 2, 0, 0, 0, time.UTC) // Tuesday 02:00 UTC
	resPeak := eng.Resolve(ResolveRequest{Provider: "deepseek", Model: "deepseek-chat", OccurredAt: peakTime})
	if !resPeak.Found || resPeak.PeakFactor != 2.0 || !almostEqual(resPeak.Price.Input, 0.56, 1e-9) {
		t.Fatalf("expected DeepSeek peak 2x ($0.56), got %+v", resPeak)
	}
	holidayTime := time.Date(2026, 10, 1, 2, 0, 0, 0, time.UTC) // National Day holiday
	resHol := eng.Resolve(ResolveRequest{Provider: "deepseek", Model: "deepseek-chat", OccurredAt: holidayTime})
	if !resHol.Found || resHol.PeakFactor != 1.0 || !almostEqual(resHol.Price.Input, 0.28, 1e-9) {
		t.Fatalf("expected DeepSeek CN holiday off-peak 1x ($0.28), got %+v", resHol)
	}
}

// 5. Offline bundled fallback, atomic disk cache, content dedup & OpenRouter parsing (Section 10.5)
func TestOfflineFallbackAndSyncLifecycle(t *testing.T) {
	tmpDir := t.TempDir()

	// Unreachable remote URL -> bundled snapshot still works immediately!
	cat := NewCatalog(CatalogOptions{
		CatalogURL: "http://127.0.0.1:1/unreachable",
		CacheDir:   tmpDir,
	})
	st := cat.Status()
	if st.Source != "bundled_snapshot" || st.ModelCount < 15 {
		t.Fatalf("expected bundled_snapshot seeded on cold start, got %+v", st)
	}
	if err := cat.Sync(context.Background()); err == nil {
		t.Fatalf("expected sync error for unreachable URL")
	}
	// Still resolves prices after failed sync
	if p, _, ok := cat.PricedBy([]string{"openai"}, "gpt-4o"); !ok || p.Input != 2.5 {
		t.Fatalf("bundled fallback failed after unreachable sync: ok=%v p=%+v", ok, p)
	}

	// Mock remote models.dev server + content deduplication (generation does NOT bump on identical payload)
	var hits atomic.Int32
	payload := `{"openai":{"id":"openai","api":"https://api.openai.com/v1","models":{"gpt-9":{"id":"gpt-9","cost":{"input":9.0,"output":18.0}}}}}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(payload))
	}))
	defer srv.Close()

	cat2 := NewCatalog(CatalogOptions{CatalogURL: srv.URL, CacheDir: tmpDir})
	if err := cat2.Sync(context.Background()); err != nil {
		t.Fatalf("first sync failed: %v", err)
	}
	gen1 := cat2.Status().Generation
	if p, _, ok := cat2.PricedBy([]string{"openai"}, "gpt-9"); !ok || p.Input != 9.0 {
		t.Fatalf("expected synced gpt-9 price 9.0, got ok=%v p=%+v", ok, p)
	}
	// Second sync with identical bytes should touch mtime only and NOT bump generation
	if err := cat2.Sync(context.Background()); err != nil {
		t.Fatalf("second sync failed: %v", err)
	}
	if cat2.Status().Generation != gen1 {
		t.Fatalf("expected identical sync payload to skip index rebuild: gen1=%d gen2=%d", gen1, cat2.Status().Generation)
	}
	if _, err := os.Stat(filepath.Join(tmpDir, "models-dev-api.json")); err != nil {
		t.Fatalf("expected atomic disk cache file to exist: %v", err)
	}

	// OpenRouter per-token string parsing & exact decimal export
	orPrice, ok := ParseOpenRouterPricing(OpenRouterPricing{
		Prompt:          "0.0000003",
		Completion:      "0.0000015",
		InputCacheRead:  "0.000000075",
		InputCacheWrite: "0.000000375",
	})
	if !ok || !almostEqual(orPrice.Input, 0.3, 1e-9) || !almostEqual(orPrice.Output, 1.5, 1e-9) || !almostEqual(orPrice.CacheRead, 0.075, 1e-9) {
		t.Fatalf("OpenRouter pricing parse mismatch: %+v", orPrice)
	}
	if dec := FormatPerTokenDecimal(0.3); dec != "0.0000003" {
		t.Fatalf("FormatPerTokenDecimal(0.3) = %q, want 0.0000003", dec)
	}
}
