//go:build integration

package ledger_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/controlplane/ledger"
	"go-voy/pkg/controlplane/reconcile"
	"go-voy/pkg/stats"
)

func openIntegrationPG(t *testing.T) *ledger.PostgresStore {
	t.Helper()
	dsn := os.Getenv("AIGW_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("AIGW_TEST_PG_DSN not set; skipping PostgreSQL integration test")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("db.PingContext: %v", err)
	}
	store := ledger.NewPostgresStore(db)
	if err := store.InitSchema(ctx); err != nil {
		t.Fatalf("InitSchema: %v", err)
	}
	return store
}

func TestPostgresStoreIdempotencyAndConcurrency(t *testing.T) {
	store := openIntegrationPG(t)
	ctx := context.Background()

	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	resID := "pg-res-" + suffix
	reqUUID := "pg-req-" + suffix

	if err := store.UpsertPricingRule(ctx, ledger.PricingRule{
		PricingVersion:    "v1",
		Provider:          "openai",
		UpstreamModel:     "gpt-4o",
		Currency:          "USD",
		InputMicrosPer1K:  1000,
		OutputMicrosPer1K: 2000,
	}); err != nil {
		t.Fatalf("UpsertPricingRule: %v", err)
	}

	// Simulate concurrent RESERVE, duplicate RESERVE, and UsageReport arrival.
	est := int64(500)
	act := int64(320)
	id := &aigwv1.RequestIdentity{TeamId: "team-pg", MemberId: "mem-1", VirtualKeyId: "vk_pg001"}

	reserveEv := &aigwv1.BillingEvent{
		EventId:               "ev-res-" + suffix,
		RequestUuid:           reqUUID,
		ReservationId:         resID,
		OccurredAt:            timestamppb.Now(),
		Identity:              id,
		EventType:             aigwv1.BillingEventType_BILLING_RESERVE,
		Currency:              "USD",
		EstimatedAmountMicros: proto.Int64(est),
		PricingVersion:        "v1",
	}

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, conflict, err := store.ApplyBillingEvent(ctx, reserveEv); err != nil || conflict {
				t.Errorf("concurrent RESERVE failed: conflict=%v err=%v", conflict, err)
			}
		}()
	}
	wg.Wait()

	settleEv := &aigwv1.BillingEvent{
		EventId:            "ev-settle-" + suffix,
		RequestUuid:        reqUUID,
		ReservationId:      resID,
		OccurredAt:         timestamppb.Now(),
		Identity:           id,
		EventType:          aigwv1.BillingEventType_BILLING_SETTLE,
		Currency:           "USD",
		ActualAmountMicros: proto.Int64(act),
		PricingVersion:     "v1",
	}
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, conflict, err := store.ApplyBillingEvent(ctx, settleEv); err != nil || conflict {
				t.Errorf("concurrent SETTLE failed: conflict=%v err=%v", conflict, err)
			}
		}()
	}
	wg.Wait()

	// Duplicate usage report idempotency.
	ur := &aigwv1.UsageReport{
		EventId:          "ev-usage-" + suffix,
		RequestUuid:      reqUUID,
		NodeId:           "govoy-pg-it",
		OccurredAt:       timestamppb.Now(),
		Identity:         id,
		RequestedModel:   "gpt-4o",
		UpstreamModel:    "gpt-4o",
		ApiPath:          "/v1/chat/completions",
		ResponseCode:     200,
		TokenUsageSource: aigwv1.TokenUsageSource_TOKEN_USAGE_UPSTREAM,
		PromptTokens:     100,
		CompletionTokens: 110,
		TotalTokens:      210,
		PricingVersion:   "v1",
	}
	dup1, err := store.SaveUsageReport(ctx, ur)
	if err != nil || dup1 {
		t.Fatalf("first SaveUsageReport: dup=%v err=%v", dup1, err)
	}
	dup2, err := store.SaveUsageReport(ctx, ur)
	if err != nil || !dup2 {
		t.Fatalf("second SaveUsageReport expected duplicate=true, got dup=%v err=%v", dup2, err)
	}

	sum, err := store.LedgerSum(ctx, resID)
	if err != nil {
		t.Fatalf("LedgerSum: %v", err)
	}
	if sum != act {
		t.Fatalf("expected balanced ledger sum=%d micros, got %d", act, sum)
	}
}

func TestPostgresSweeperAndUnknownReconcile(t *testing.T) {
	store := openIntegrationPG(t)
	ctx := context.Background()
	reg := stats.NewRegistry()
	sweeper := reconcile.NewSweeper(store, reg)

	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	id := &aigwv1.RequestIdentity{TeamId: "team-pg", MemberId: "mem-1", VirtualKeyId: "vk_pg002"}

	// 1. Expired reservation is swept to EXPIRED without mutating hold to 0.
	expResID := "pg-exp-" + suffix
	past := time.Now().Add(-30 * time.Minute)
	if _, _, err := store.ApplyBillingEvent(ctx, &aigwv1.BillingEvent{
		EventId:               "ev-exp-res-" + suffix,
		RequestUuid:           "req-exp-" + suffix,
		ReservationId:         expResID,
		OccurredAt:            timestamppb.New(past),
		Identity:              id,
		EventType:             aigwv1.BillingEventType_BILLING_RESERVE,
		Currency:              "USD",
		EstimatedAmountMicros: proto.Int64(400),
		PricingVersion:        "v1",
	}); err != nil {
		t.Fatalf("reserve expired test: %v", err)
	}
	if _, err := sweeper.SweepExpired(ctx, time.Now().Add(2*time.Hour)); err != nil {
		t.Fatalf("SweepExpired: %v", err)
	}
	rec, ok, err := store.GetReservation(ctx, expResID)
	if err != nil || !ok || rec.State != ledger.StateExpired {
		t.Fatalf("expected EXPIRED state, got ok=%v state=%v err=%v", ok, rec, err)
	}

	// 2. UNKNOWN reservation reconciles to SETTLED when late UsageReport arrives.
	unkResID := "pg-unk-" + suffix
	unkReqUUID := "req-unk-" + suffix
	if _, _, err := store.ApplyBillingEvent(ctx, &aigwv1.BillingEvent{
		EventId:               "ev-unk-res-" + suffix,
		RequestUuid:           unkReqUUID,
		ReservationId:         unkResID,
		OccurredAt:            timestamppb.Now(),
		Identity:              id,
		EventType:             aigwv1.BillingEventType_BILLING_RESERVE,
		Currency:              "USD",
		EstimatedAmountMicros: proto.Int64(600),
		PricingVersion:        "v1",
	}); err != nil {
		t.Fatalf("reserve unknown test: %v", err)
	}
	if _, _, err := store.ApplyBillingEvent(ctx, &aigwv1.BillingEvent{
		EventId:       "ev-unk-mark-" + suffix,
		RequestUuid:   unkReqUUID,
		ReservationId: unkResID,
		OccurredAt:    timestamppb.Now(),
		Identity:      id,
		EventType:     aigwv1.BillingEventType_BILLING_UNKNOWN,
		Currency:      "USD",
		Reason:        "upstream_timeout",
	}); err != nil {
		t.Fatalf("mark unknown: %v", err)
	}
	if _, err := store.SaveUsageReport(ctx, &aigwv1.UsageReport{
		EventId:          "ev-unk-usage-" + suffix,
		RequestUuid:      unkReqUUID,
		NodeId:           "govoy-pg-it",
		OccurredAt:       timestamppb.Now(),
		Identity:         id,
		RequestedModel:   "gpt-4o",
		UpstreamModel:    "gpt-4o",
		ResponseCode:     200,
		TokenUsageSource: aigwv1.TokenUsageSource_TOKEN_USAGE_UPSTREAM,
		PromptTokens:     50,
		CompletionTokens: 50,
		TotalTokens:      100,
		PricingVersion:   "v1",
		Attempts: []*aigwv1.AttemptReport{{
			Provider: "openai",
			Cluster:  "openai_main",
			Billable: true,
		}},
	}); err != nil {
		t.Fatalf("late SaveUsageReport: %v", err)
	}
	if _, err := sweeper.ReconcileUnknown(ctx, time.Now()); err != nil {
		t.Fatalf("ReconcileUnknown: %v", err)
	}
	recUnk, ok, err := store.GetReservation(ctx, unkResID)
	if err != nil || !ok || recUnk.State != ledger.StateSettled {
		t.Fatalf("expected SETTLED after late usage reconcile, got ok=%v rec=%+v err=%v", ok, recUnk, err)
	}
}
