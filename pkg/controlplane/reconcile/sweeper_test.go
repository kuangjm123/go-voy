package reconcile

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/controlplane/ledger"
	"go-voy/pkg/stats"
)

func TestSweepExpiredAndReconcileUnknown(t *testing.T) {
	ctx := context.Background()
	store := ledger.NewMemoryStore()
	store.SetReservationTTL(10 * time.Second)
	_ = store.UpsertPricingRule(ctx, ledger.PricingRule{
		PricingVersion:    "v1",
		Provider:          "openai",
		UpstreamModel:     "gpt-4o",
		Currency:          "USD",
		InputMicrosPer1K:  1000,
		OutputMicrosPer1K: 2000,
	})

	t0 := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	est := int64(50000)

	// 1. Overdue RESERVED reservation -> swept to EXPIRED with delta=0 (still holds 50000).
	if _, _, err := store.ApplyBillingEvent(ctx, &aigwv1.BillingEvent{
		EventId:               "res-exp",
		RequestUuid:           "req-exp",
		ReservationId:         "res-exp",
		OccurredAt:            timestamppb.New(t0),
		EventType:             aigwv1.BillingEventType_BILLING_RESERVE,
		Currency:              "USD",
		EstimatedAmountMicros: &est,
		PricingVersion:        "v1",
	}); err != nil {
		t.Fatal(err)
	}

	reg := stats.NewRegistry()
	sw := NewSweeper(store, reg)
	swept, err := sw.SweepExpired(ctx, t0.Add(20*time.Second))
	if err != nil || swept != 1 {
		t.Fatalf("SweepExpired = %d, err=%v", swept, err)
	}
	rExp, _, _ := store.GetReservation(ctx, "res-exp")
	if rExp.State != ledger.StateExpired {
		t.Fatalf("state = %s, want EXPIRED", rExp.State)
	}
	if sum, _ := store.LedgerSum(ctx, "res-exp"); sum != 50000 {
		t.Fatalf("EXPIRED reservation must preserve hold: sum=%d, want 50000", sum)
	}

	// Re-running sweep is idempotent.
	if swept2, _ := sw.SweepExpired(ctx, t0.Add(30*time.Second)); swept2 != 0 {
		t.Fatalf("expected 0 on idempotent sweep, got %d", swept2)
	}

	// 2. UNKNOWN reservation receives late UsageReport -> ReconcileUnknown settles and refunds diff.
	if _, _, err := store.ApplyBillingEvent(ctx, &aigwv1.BillingEvent{
		EventId:               "res-unk",
		RequestUuid:           "req-unk",
		ReservationId:         "res-unk",
		OccurredAt:            timestamppb.New(t0),
		EventType:             aigwv1.BillingEventType_BILLING_RESERVE,
		Currency:              "USD",
		EstimatedAmountMicros: &est,
		PricingVersion:        "v1",
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.ApplyBillingEvent(ctx, &aigwv1.BillingEvent{
		EventId:       "unk-1",
		RequestUuid:   "req-unk",
		ReservationId: "res-unk",
		OccurredAt:    timestamppb.New(t0.Add(time.Second)),
		EventType:     aigwv1.BillingEventType_BILLING_UNKNOWN,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.SaveUsageReport(ctx, &aigwv1.UsageReport{
		EventId:          "usage-unk",
		RequestUuid:      "req-unk",
		UpstreamModel:    "gpt-4o",
		TokenUsageSource: aigwv1.TokenUsageSource_TOKEN_USAGE_UPSTREAM,
		PromptTokens:     1000,
		CompletionTokens: 1000,
		TotalTokens:      2000,
		Attempts:         []*aigwv1.AttemptReport{{Provider: "openai", StatusCode: 200}},
	}); err != nil {
		t.Fatal(err)
	}

	settled, err := sw.ReconcileUnknown(ctx, t0.Add(5*time.Second))
	if err != nil || settled != 1 {
		t.Fatalf("ReconcileUnknown = %d, err=%v", settled, err)
	}
	rUnk, _, _ := store.GetReservation(ctx, "res-unk")
	if rUnk.State != ledger.StateSettled {
		t.Fatalf("state = %s, want SETTLED", rUnk.State)
	}
	// 1000*1000/1000 + 1000*2000/1000 = 3000 micros.
	if sum, _ := store.LedgerSum(ctx, "res-unk"); sum != 3000 {
		t.Fatalf("reconciled LedgerSum = %d, want 3000", sum)
	}
}
