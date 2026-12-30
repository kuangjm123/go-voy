package policy

import (
	"context"
	"errors"
	"testing"
	"time"

	"go-voy/pkg/aigw"
	"go-voy/pkg/config"
	"go-voy/pkg/policy/redistest"
	"go-voy/pkg/stats"
)

func metricVal(t *testing.T, reg *stats.Registry, name string) float64 {
	t.Helper()
	for _, m := range reg.Snapshot() {
		if m.Name == name {
			return m.Value
		}
	}
	return 0
}

func TestRedisQPMTPMConcurrencyAndQuotaAtomicity(t *testing.T) {
	rs := redistest.New(t)
	reg := stats.NewRegistry()
	eng, err := NewEngine(&config.RedisConfig{
		Address:          rs.Addr(),
		OperationTimeout: config.Duration(200 * time.Millisecond),
	}, reg)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()

	ctx := context.Background()
	fixedNow := time.Date(2026, 12, 12, 15, 50, 0, 0, time.UTC)
	eng.redis.now = func() time.Time { return fixedNow }

	// 1. GCRA QPM enforcement
	qpmLimit := uint64(60)
	burstLimit := uint64(2)
	rl := &aigw.RateLimitPolicy{
		Name:        "ratelimit/test",
		QPM:         &qpmLimit,
		Burst:       &burstLimit,
		FailureMode: aigw.FailClosed,
		Backend:     aigw.BackendRedis,
	}
	for i := 0; i < 2; i++ {
		res, err := eng.CheckGCRA(ctx, GCRACheckRequest{Layer: LayerKey, Subject: "vk_1", Policy: rl})
		if err != nil || !res.Allowed {
			t.Fatalf("CheckGCRA %d = %+v, err=%v", i, res, err)
		}
	}
	if res, err := eng.CheckGCRA(ctx, GCRACheckRequest{Layer: LayerKey, Subject: "vk_1", Policy: rl}); err != nil || res.Allowed || res.RetryAfter <= 0 {
		t.Fatalf("expected 3rd QPM rejected with retryAfter > 0, got res=%+v err=%v", res, err)
	}

	// 2. Concurrency lease: TTL expiry & unique token release (no policyName in Redis key!)
	concLimit := uint32(1)
	rlConc := &aigw.RateLimitPolicy{
		Name:        "ratelimit/conc",
		Concurrency: &concLimit,
		FailureMode: aigw.FailClosed,
		Backend:     aigw.BackendRedis,
	}
	s1, err := eng.AcquireStage2(ctx, Stage2Request{
		Concurrency: []ConcurrencyBucketRequest{{Layer: LayerTeam, Subject: "team_1", TTL: 50 * time.Millisecond, Policies: []*aigw.RateLimitPolicy{rlConc}}},
	})
	if err != nil || !s1.Allowed || len(s1.ConcLeases) != 1 {
		t.Fatalf("AcquireStage2 conc 1: res=%+v err=%v", s1, err)
	}
	if s2, err := eng.AcquireStage2(ctx, Stage2Request{
		Concurrency: []ConcurrencyBucketRequest{{Layer: LayerTeam, Subject: "team_1", TTL: 50 * time.Millisecond, Policies: []*aigw.RateLimitPolicy{rlConc}}},
	}); err != nil || s2.Allowed {
		t.Fatalf("expected 2nd concurrent acquire rejected")
	}
	// Advance time past lease1 TTL -> lease2 succeeds; releasing stale lease1 must NOT delete lease2!
	fixedNow = fixedNow.Add(60 * time.Millisecond)
	s3, err := eng.AcquireStage2(ctx, Stage2Request{
		Concurrency: []ConcurrencyBucketRequest{{Layer: LayerTeam, Subject: "team_1", TTL: 5 * time.Second, Policies: []*aigw.RateLimitPolicy{rlConc}}},
	})
	if err != nil || !s3.Allowed {
		t.Fatalf("AcquireStage2 after TTL expiry: res=%+v err=%v", s3, err)
	}
	if err := eng.FinalizeBatch(ctx, s1.ConcLeases, nil, nil, QuotaReleased, 0, 0); err != nil {
		t.Fatal(err)
	}
	if rs.ZCard("aigw:conc:{t:team_1}") != 1 {
		t.Fatalf("releasing stale lease1 deleted active lease2!")
	}
	if err := eng.FinalizeBatch(ctx, s3.ConcLeases, nil, nil, QuotaReleased, 0, 0); err != nil {
		t.Fatal(err)
	}
	if rs.ZCard("aigw:conc:{t:team_1}") != 0 {
		t.Fatalf("expected 0 active leases after releasing lease2")
	}

	// 3. TPM reserve, settle (refunds difference), idempotency
	tpmLimit := uint64(100)
	rlTPM := &aigw.RateLimitPolicy{
		Name:        "ratelimit/tpm",
		TPM:         &tpmLimit,
		FailureMode: aigw.FailClosed,
		Backend:     aigw.BackendRedis,
	}
	t1, err := eng.AcquireStage2(ctx, Stage2Request{
		TPM: []TPMBucketRequest{{Layer: LayerKey, Subject: "vk_1", ModelBucket: "gpt-4o", ReservationID: "res-1", Estimated: 80, Policies: []*aigw.RateLimitPolicy{rlTPM}}},
	})
	if err != nil || !t1.Allowed {
		t.Fatalf("ReserveTPM: res=%+v err=%v", t1, err)
	}
	if t2, _ := eng.AcquireStage2(ctx, Stage2Request{
		TPM: []TPMBucketRequest{{Layer: LayerKey, Subject: "vk_1", ModelBucket: "gpt-4o", ReservationID: "res-2", Estimated: 30, Policies: []*aigw.RateLimitPolicy{rlTPM}}},
	}); t2.Allowed {
		t.Fatal("expected res-2 to exceed TPM limit (80+30 > 100)")
	}
	// Settle res-1 at actual=30 -> refunds 50 -> res-2 (30) now fits!
	if err := eng.FinalizeBatch(ctx, nil, t1.TPMReservations, nil, QuotaSettled, 30, 0); err != nil {
		t.Fatal(err)
	}
	// Duplicate Settle must be a no-op.
	if err := eng.FinalizeBatch(ctx, nil, t1.TPMReservations, nil, QuotaSettled, 10, 0); err != nil {
		t.Fatal(err)
	}
	if t2, err := eng.AcquireStage2(ctx, Stage2Request{
		TPM: []TPMBucketRequest{{Layer: LayerKey, Subject: "vk_1", ModelBucket: "gpt-4o", ReservationID: "res-2", Estimated: 30, Policies: []*aigw.RateLimitPolicy{rlTPM}}},
	}); err != nil || !t2.Allowed {
		t.Fatalf("expected res-2 to succeed after TPM settle refund: res=%+v err=%v", t2, err)
	}

	// 4. Quota timezone alignment + SETTLED / RELEASED / UNKNOWN state machine
	soft := uint64(400)
	qPol := &aigw.QuotaPolicy{
		Name:           "quota/shanghai",
		Period:         aigw.PeriodDaily,
		Timezone:       "Asia/Shanghai", // UTC+8: 15:50 UTC is 23:50 on 2026-12-12
		Unit:           aigw.UnitTokens,
		HardLimit:      1000,
		SoftLimit:      &soft,
		MaxReservation: 500,
		FailureMode:    aigw.FailClosed,
	}
	q1, err := eng.AcquireStage2(ctx, Stage2Request{
		Quotas: []QuotaLedgerRequest{{
			Layer: LayerTeam, StableID: "team_1", ReservationID: "q-1",
			Unit: aigw.UnitTokens, Period: aigw.PeriodDaily, Timezone: "Asia/Shanghai",
			Estimated: 450, Now: fixedNow, Policies: []*aigw.QuotaPolicy{qPol},
		}},
	})
	if err != nil || !q1.Allowed || !q1.SoftBreached {
		t.Fatalf("ReserveQuota q-1: res=%+v err=%v", q1, err)
	}
	if q1.QuotaReservations[0].PeriodKey != "2026-12-12" {
		t.Fatalf("PeriodKey = %q, want 2026-12-12 in Asia/Shanghai", q1.QuotaReservations[0].PeriodKey)
	}
	if err := eng.FinalizeBatch(ctx, nil, nil, q1.QuotaReservations, QuotaSettled, 200, 0); err != nil {
		t.Fatal(err)
	}
	cKey := QuotaLedgerKey(LayerTeam, "team_1", aigw.UnitTokens, "", aigw.PeriodDaily, "Asia/Shanghai", "2026-12-12")
	if got := rs.Get(cKey); got != 200 {
		t.Fatalf("quota counter after settle = %d, want 200", got)
	}

	// Reserve q-2 (300) then MarkQuotaUnknown -> stays 500 (never refunds!)
	q2, err := eng.AcquireStage2(ctx, Stage2Request{
		Quotas: []QuotaLedgerRequest{{
			Layer: LayerTeam, StableID: "team_1", ReservationID: "q-2",
			Unit: aigw.UnitTokens, Period: aigw.PeriodDaily, Timezone: "Asia/Shanghai",
			Estimated: 300, Now: fixedNow, Policies: []*aigw.QuotaPolicy{qPol},
		}},
	})
	if err != nil || !q2.Allowed {
		t.Fatalf("ReserveQuota q-2: res=%+v err=%v", q2, err)
	}
	if err := eng.FinalizeBatch(ctx, nil, nil, q2.QuotaReservations, QuotaUnknown, 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := eng.FinalizeBatch(ctx, nil, nil, q2.QuotaReservations, QuotaReleased, 0, 0); err != nil {
		t.Fatal(err)
	}
	if got := rs.Get(cKey); got != 500 {
		t.Fatalf("UNKNOWN quota must not be refunded: counter=%d, want 500", got)
	}
	if st := rs.HashField(QuotaReceiptKey(LayerTeam, "team_1", "q-2"), "state"); st != "UNKNOWN" {
		t.Fatalf("q-2 state = %q, want UNKNOWN", st)
	}

	// Reserve q-3 (100) then ReleaseQuota -> refunds 100 back to 500.
	q3, err := eng.AcquireStage2(ctx, Stage2Request{
		Quotas: []QuotaLedgerRequest{{
			Layer: LayerTeam, StableID: "team_1", ReservationID: "q-3",
			Unit: aigw.UnitTokens, Period: aigw.PeriodDaily, Timezone: "Asia/Shanghai",
			Estimated: 100, Now: fixedNow, Policies: []*aigw.QuotaPolicy{qPol},
		}},
	})
	if err != nil || !q3.Allowed {
		t.Fatal(err)
	}
	if err := eng.FinalizeBatch(ctx, nil, nil, q3.QuotaReservations, QuotaReleased, 0, 0); err != nil {
		t.Fatal(err)
	}
	if got := rs.Get(cKey); got != 500 {
		t.Fatalf("quota counter after release = %d, want 500", got)
	}
}

func TestRedisFailureModeOpenAndClosed(t *testing.T) {
	rs := redistest.New(t)
	reg := stats.NewRegistry()
	eng, err := NewEngine(&config.RedisConfig{
		Address:          rs.Addr(),
		OperationTimeout: config.Duration(50 * time.Millisecond),
	}, reg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// Shut down Redis to simulate backend outage.
	rs.Close()

	qpm := uint64(60)
	closedPol := &aigw.RateLimitPolicy{
		Name:        "ratelimit/closed",
		QPM:         &qpm,
		FailureMode: aigw.FailClosed,
		Backend:     aigw.BackendRedis,
	}
	openPol := &aigw.RateLimitPolicy{
		Name:        "ratelimit/open",
		QPM:         &qpm,
		FailureMode: aigw.FailOpen,
		Backend:     aigw.BackendRedis,
	}

	if _, err := eng.CheckGCRA(context.Background(), GCRACheckRequest{Layer: LayerKey, Subject: "k1", Policy: closedPol}); !errors.Is(err, ErrBackendUnavailable) {
		t.Fatalf("expected ErrBackendUnavailable for FailClosed, got %v", err)
	}
	res, err := eng.CheckGCRA(context.Background(), GCRACheckRequest{Layer: LayerKey, Subject: "k1", Policy: openPol})
	if err != nil || !res.Allowed {
		t.Fatalf("expected FailOpen to degrade to local and allow request, got res=%+v err=%v", res, err)
	}
	if got := metricVal(t, reg, "redis.policy_error_total.gcra"); got != 2 {
		t.Fatalf("redis.policy_error_total.gcra = %v, want 2", got)
	}
	if got := metricVal(t, reg, "aigw.policy_fail_open_total.gcra"); got != 1 {
		t.Fatalf("aigw.policy_fail_open_total.gcra = %v, want 1", got)
	}
}
