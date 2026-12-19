package ledger

import (
	"testing"

	aigwv1 "go-voy/api/aigw/v1"
)

func TestModelAwareAndCacheDetailedPricing(t *testing.T) {
	rules := map[pricingKey]PricingRule{
		{version: "v1", provider: "openai", model: "gpt-4o"}: {
			PricingVersion:         "v1",
			Provider:               "openai",
			UpstreamModel:          "gpt-4o",
			Currency:               "USD",
			InputMicrosPer1K:       2500,
			OutputMicrosPer1K:      10000,
			CachedInputMicrosPer1K: 1250,
		},
		{version: "v1", provider: "openai", model: "gpt-4o-mini"}: {
			PricingVersion:    "v1",
			Provider:          "openai",
			UpstreamModel:     "gpt-4o-mini",
			Currency:          "USD",
			InputMicrosPer1K:  150,
			OutputMicrosPer1K: 600,
		},
	}

	// Exact model match must pick gpt-4o-mini (150 + 600 = 750), never gpt-4o!
	evMini := &aigwv1.BillingEvent{
		PricingVersion:   "v1",
		UpstreamModel:    "gpt-4o-mini",
		PromptTokens:     1000,
		CompletionTokens: 1000,
		Attempts:         []*aigwv1.AttemptReport{{Provider: "openai"}},
	}
	if got := ComputeEventActualMicros(rules, evMini); got != 750 {
		t.Fatalf("gpt-4o-mini actual micros = %d, want 750", got)
	}

	// Cached input discount on gpt-4o: 400 regular input (@2500/1k = 1000) + 600 cached (@1250/1k = 750) + 1000 output (@10000/1k = 10000) = 11750.
	evCached := &aigwv1.BillingEvent{
		PricingVersion:    "v1",
		UpstreamModel:     "gpt-4o",
		PromptTokens:      1000,
		CachedInputTokens: 600,
		CompletionTokens:  1000,
		Attempts:          []*aigwv1.AttemptReport{{Provider: "openai"}},
	}
	if got := ComputeEventActualMicros(rules, evCached); got != 11750 {
		t.Fatalf("gpt-4o cached actual micros = %d, want 11750", got)
	}
}
