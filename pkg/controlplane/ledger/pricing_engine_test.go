package ledger

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/controlplane/pricing"
)

func TestLedgerAutoPricingAndQueryTimeRepricing(t *testing.T) {
	ctx := context.Background()
	st := NewMemoryStore()
	eng := pricing.NewEngine(nil) // seeded with embedded models.dev snapshot
	st.SetPricingEngine(eng)

	// 1. Billing SETTLE with NO manual pricing_rules -> automatically resolves gpt-4o from models.dev catalog!
	// gpt-4o: input=$2.5/1M, output=$10.0/1M, cache_read=$1.25/1M
	// Prompt=1000 (cached=400 -> regular input=600), Completion=200
	// Cost = (600*2.5 + 400*1.25 + 200*10.0) / 1e6 = 4000 / 1e6 USD = 4000 micros.
	est := int64(10000)
	_, _, err := st.ApplyBillingEvent(ctx, &aigwv1.BillingEvent{
		EventId:               "ev-res-1",
		RequestUuid:           "req-1",
		ReservationId:         "res-1",
		EventType:             aigwv1.BillingEventType_BILLING_RESERVE,
		Currency:              "USD",
		EstimatedAmountMicros: &est,
		Identity:              &aigwv1.RequestIdentity{TeamId: "team-a", VirtualKeyId: "vk-1"},
	})
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}

	_, conflict, err := st.ApplyBillingEvent(ctx, &aigwv1.BillingEvent{
		EventId:           "ev-settle-1",
		RequestUuid:       "req-1",
		ReservationId:     "res-1",
		EventType:         aigwv1.BillingEventType_BILLING_SETTLE,
		Currency:          "USD",
		PromptTokens:      1000,
		CachedInputTokens: 400,
		CompletionTokens:  200,
		TotalTokens:       1200,
		UpstreamModel:     "gpt-4o",
		Attempts:          []*aigwv1.AttemptReport{{Provider: "openai"}},
		Identity:          &aigwv1.RequestIdentity{TeamId: "team-a", VirtualKeyId: "vk-1"},
	})
	if err != nil || conflict {
		t.Fatalf("settle: err=%v conflict=%v", err, conflict)
	}
	sum, err := st.LedgerSum(ctx, "res-1")
	if err != nil || sum != 4000 {
		t.Fatalf("expected auto-priced ledger sum 4000 micros, got %d (err=%v)", sum, err)
	}

	// 2. Raw UsageReport without billing events -> query-time dynamic pricing computes cost & reflects later overrides!
	_, err = st.SaveUsageReport(ctx, &aigwv1.UsageReport{
		EventId:          "usage-1",
		RequestUuid:      "req-usage-only",
		OccurredAt:       timestamppb.New(time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)),
		Identity:         &aigwv1.RequestIdentity{TeamId: "team-b", VirtualKeyId: "vk-2"},
		RequestedModel:   "deepseek-chat",
		UpstreamModel:    "deepseek-chat",
		ResponseCode:     200,
		PromptTokens:     1_000_000,
		CompletionTokens: 1_000_000,
		TotalTokens:      2_000_000,
		Attempts:         []*aigwv1.AttemptReport{{Provider: "deepseek"}},
	})
	if err != nil {
		t.Fatalf("save usage: %v", err)
	}

	// Off-peak UTC 12:00: deepseek-chat input=$0.28 + output=$0.42 = $0.70 = 700,000 micros
	summary, err := st.GetUsageSummary(ctx, "team-b", time.Time{})
	if err != nil {
		t.Fatalf("summary: %v", err)
	}
	if summary.ComputedSpendMicros != 700_000 || summary.TotalSpendMicros != 700_000 {
		t.Fatalf("expected dynamic computed spend 700000 micros, got %+v", summary)
	}

	// Apply a 0.5x channel discount for deepseek -> historical summary immediately recalculates to 350,000 micros!
	if err := eng.SetOverrides(pricing.OverridesConfig{
		Providers: map[string]pricing.ProviderPricingConfig{
			"deepseek": {PriceRate: 0.5},
		},
	}); err != nil {
		t.Fatalf("SetOverrides: %v", err)
	}
	summary2, err := st.GetUsageSummary(ctx, "team-b", time.Time{})
	if err != nil {
		t.Fatalf("summary2: %v", err)
	}
	if summary2.ComputedSpendMicros != 350_000 {
		t.Fatalf("expected retroactive recalculated spend 350000 micros, got %+v", summary2)
	}
}
