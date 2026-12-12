package ledger

import (
	"context"
	"testing"

	aigwv1 "go-voy/api/aigw/v1"
)

func TestIdempotentConsumeOutOfOrderAndBalance(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()

	if err := store.UpsertPricingRule(ctx, PricingRule{
		PricingVersion:    "v1",
		Provider:          "openai",
		UpstreamModel:     "gpt-4o",
		Currency:          "USD",
		InputMicrosPer1K:  2500,
		OutputMicrosPer1K: 10000,
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Verify integer micros calculation: 1000 input (2500) + 500 output (5000) = 7500 micros.
	est := int64(20000)
	resEv := &aigwv1.BillingEvent{
		EventId:               "ev-res-1",
		RequestUuid:           "req-uuid-1",
		ReservationId:         "res-1",
		EventType:             aigwv1.BillingEventType_BILLING_RESERVE,
		Currency:              "USD",
		EstimatedAmountMicros: &est,
		PricingVersion:        "v1",
		Identity:              &aigwv1.RequestIdentity{TeamId: "t1", MemberId: "m1", VirtualKeyId: "vk_1"},
	}
	settleEv := &aigwv1.BillingEvent{
		EventId:          "ev-settle-1",
		RequestUuid:      "req-uuid-1",
		ReservationId:    "res-1",
		EventType:        aigwv1.BillingEventType_BILLING_SETTLE,
		Currency:         "USD",
		PromptTokens:     1000,
		CompletionTokens: 500,
		TotalTokens:      1500,
		TokenUsageSource: aigwv1.TokenUsageSource_TOKEN_USAGE_UPSTREAM,
		PricingVersion:   "v1",
		Identity:         &aigwv1.RequestIdentity{TeamId: "t1", MemberId: "m1", VirtualKeyId: "vk_1"},
		Attempts:         []*aigwv1.AttemptReport{{Provider: "openai", StatusCode: 200, Billable: true}},
	}

	// Deliver RESERVE 3 times -> idempotent, only 1 ledger entry.
	for i := 0; i < 3; i++ {
		dup, conflict, err := store.ApplyBillingEvent(ctx, resEv)
		if err != nil || conflict {
			t.Fatalf("Apply RESERVE %d: dup=%v conflict=%v err=%v", i, dup, conflict, err)
		}
		if i > 0 && !dup {
			t.Fatalf("expected duplicate=true on retry %d", i)
		}
	}

	// Deliver SETTLE twice -> idempotent, sum(ledger_entries) == 7500.
	for i := 0; i < 2; i++ {
		dup, conflict, err := store.ApplyBillingEvent(ctx, settleEv)
		if err != nil || conflict {
			t.Fatalf("Apply SETTLE %d: dup=%v conflict=%v err=%v", i, dup, conflict, err)
		}
		if i > 0 && !dup {
			t.Fatalf("expected duplicate=true on settle retry %d", i)
		}
	}
	sum, _ := store.LedgerSum(ctx, "res-1")
	if sum != 7500 {
		t.Fatalf("LedgerSum(res-1) = %d, want 7500", sum)
	}
	entries, _ := store.LedgerEntries(ctx, "res-1")
	if len(entries) != 2 {
		t.Fatalf("expected 2 ledger entries, got %d", len(entries))
	}

	// 2. Out-of-order: SETTLE arrives BEFORE RESERVE on res-2 -> still balances to 7500!
	settle2 := &aigwv1.BillingEvent{
		EventId:          "ev-settle-2",
		RequestUuid:      "req-uuid-2",
		ReservationId:    "res-2",
		EventType:        aigwv1.BillingEventType_BILLING_SETTLE,
		Currency:         "USD",
		PromptTokens:     1000,
		CompletionTokens: 500,
		TotalTokens:      1500,
		PricingVersion:   "v1",
		Attempts:         []*aigwv1.AttemptReport{{Provider: "openai", StatusCode: 200, Billable: true}},
	}
	res2 := &aigwv1.BillingEvent{
		EventId:               "ev-res-2",
		RequestUuid:           "req-uuid-2",
		ReservationId:         "res-2",
		EventType:             aigwv1.BillingEventType_BILLING_RESERVE,
		Currency:              "USD",
		EstimatedAmountMicros: &est,
		PricingVersion:        "v1",
	}
	if _, _, err := store.ApplyBillingEvent(ctx, settle2); err != nil {
		t.Fatal(err)
	}
	if _, conflict, err := store.ApplyBillingEvent(ctx, res2); err != nil || !conflict {
		t.Fatalf("expected late RESERVE to report conflict=true without re-holding, got conflict=%v err=%v", conflict, err)
	}
	sum2, _ := store.LedgerSum(ctx, "res-2")
	if sum2 != 7500 {
		t.Fatalf("out-of-order LedgerSum(res-2) = %d, want 7500", sum2)
	}

	// 3. RELEASE balances to 0.
	res3 := &aigwv1.BillingEvent{
		EventId:               "ev-res-3",
		RequestUuid:           "req-uuid-3",
		ReservationId:         "res-3",
		EventType:             aigwv1.BillingEventType_BILLING_RESERVE,
		Currency:              "USD",
		EstimatedAmountMicros: &est,
	}
	rel3 := &aigwv1.BillingEvent{
		EventId:       "ev-rel-3",
		RequestUuid:   "req-uuid-3",
		ReservationId: "res-3",
		EventType:     aigwv1.BillingEventType_BILLING_RELEASE,
		Currency:      "USD",
	}
	_, _, _ = store.ApplyBillingEvent(ctx, res3)
	_, _, _ = store.ApplyBillingEvent(ctx, rel3)
	if sum3, _ := store.LedgerSum(ctx, "res-3"); sum3 != 0 {
		t.Fatalf("released LedgerSum(res-3) = %d, want 0", sum3)
	}
}
