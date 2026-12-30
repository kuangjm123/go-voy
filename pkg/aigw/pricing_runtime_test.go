package aigw

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go-voy/pkg/controlplane/pricing"
)

func TestRuntimePricingCatalogAndUnpricedPolicies(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)

	// 1. Built-in models.dev catalog prices gpt-4o (not hardcoded 10 micros/token)
	rp := DefaultRuntimePricing()
	micros, priced, err := rp.EstimateMicros("openai", "gpt-4o", 1000, 1000, now)
	if err != nil || !priced || micros <= 0 {
		t.Fatalf("expected gpt-4o priced from bundled catalog, got micros=%d priced=%v err=%v", micros, priced, err)
	}
	if micros == 2000*10 {
		t.Fatalf("expected catalog pricing, not legacy flat 10 micros/token")
	}

	// 2. Custom override in xDS PricingCatalog (e.g. self-hosted vLLM)
	in2 := 2.0
	out4 := 4.0
	zero := 0.0
	ovBytes, _ := json.Marshal(PricingCatalogPayload{
		Overrides: pricing.OverridesConfig{
			ModelPrices: map[string]pricing.ExplicitPrice{
				"vllm/my-custom-70b": {Input: &in2, Output: &out4, CacheRead: &zero, CacheWrite: &zero}, // $2/1M in, $4/1M out
			},
		},
	})
	rpCustom, err := NewRuntimePricing(&PricingCatalog{
		Name:                     "pricing/default",
		PricingVersion:           "v42",
		BaseCurrency:             "USD",
		UnpricedModelPolicy:      UnpricedReject,
		DefaultInputMicrosPer1M:  5_000_000,
		DefaultOutputMicrosPer1M: 15_000_000,
		CatalogJSON:              ovBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	if rpCustom.Version() != "v42" {
		t.Fatalf("version = %q, want v42", rpCustom.Version())
	}
	est, priced, err := rpCustom.EstimateMicros("vllm", "my-custom-70b", 500_000, 250_000, now)
	if err != nil || !priced || est != 2_000_000 { // 0.5*$2 + 0.25*$4 = $2.00 = 2_000_000 micros
		t.Fatalf("custom override estimate = (%d, %v, %v), want (2000000, true, nil)", est, priced, err)
	}

	// 3. Unpriced model with REJECT policy
	if _, _, err := rpCustom.EstimateMicros("unknown", "totally-unknown-model-xyz", 100, 100, now); !errors.Is(err, ErrUnpricedModel) {
		t.Fatalf("expected ErrUnpricedModel under REJECT, got %v", err)
	}

	// 4. Unpriced model with DEFAULT_RATE policy
	rpDefault, err := NewRuntimePricing(&PricingCatalog{
		Name:                     "pricing/default",
		UnpricedModelPolicy:      UnpricedDefaultRate,
		DefaultInputMicrosPer1M:  1_000_000, // $1/1M
		DefaultOutputMicrosPer1M: 3_000_000, // $3/1M
	})
	if err != nil {
		t.Fatal(err)
	}
	estDef, pricedDef, err := rpDefault.EstimateMicros("unknown", "totally-unknown-model-xyz", 1_000_000, 1_000_000, now)
	if err != nil || pricedDef || estDef != 4_000_000 {
		t.Fatalf("DEFAULT_RATE estimate = (%d, %v, %v), want (4000000, false, nil)", estDef, pricedDef, err)
	}

	// 5. Unpriced model with TOKEN_ONLY policy
	rpTokenOnly, err := NewRuntimePricing(&PricingCatalog{
		Name:                "pricing/default",
		UnpricedModelPolicy: UnpricedTokenOnly,
	})
	if err != nil {
		t.Fatal(err)
	}
	estTok, pricedTok, err := rpTokenOnly.EstimateMicros("unknown", "totally-unknown-model-xyz", 1000, 1000, now)
	if err != nil || pricedTok || estTok != 0 {
		t.Fatalf("TOKEN_ONLY estimate = (%d, %v, %v), want (0, false, nil)", estTok, pricedTok, err)
	}

	// 6. SettleMicros with ServedModel override
	settled, settledPriced := rpCustom.SettleMicros("vllm", "gpt-4o", "my-custom-70b", Usage{
		PromptTokens:     1_000_000,
		CompletionTokens: 500_000,
		TotalTokens:      1_500_000,
		ServedModel:      "my-custom-70b",
	}, now)
	// 1M * $2 + 0.5M * $4 = $4 = 4_000_000 micros
	if !settledPriced || settled != 4_000_000 {
		t.Fatalf("SettleMicros = (%d, %v), want (4000000, true)", settled, settledPriced)
	}
}
