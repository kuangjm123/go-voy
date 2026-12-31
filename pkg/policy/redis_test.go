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

func TestReceiptTTLShrinkAndCounterTTLSafety(t *testing.T) {
	rs := redistest.New(t)
	eng, err := NewEngine(&config.RedisConfig{
		Address:            rs.Addr(),
		OperationTimeout:   config.Duration(200 * time.Millisecond),
		ReceiptTTL:         config.Duration(20 * time.Minute),
		TerminalReceiptTTL: config.Duration(45 * time.Second),
	}, stats.NewRegistry())
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()

	ctx := context.Background()
	fixedNow := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	eng.redis.now = func() time.Time { return fixedNow }

	// 1. TPM reserve -> receipt TTL ~20m, counter TTL ~180s.
	tpmLimit := uint64(500)
	rlTPM := &aigw.RateLimitPolicy{
		Name:        "ratelimit/tpm_ttl",
		TPM:         &tpmLimit,
		FailureMode: aigw.FailClosed,
		Backend:     aigw.BackendRedis,
	}
	t1, err := eng.AcquireStage2(ctx, Stage2Request{
		TPM: []TPMBucketRequest{{
			Layer: LayerKey, Subject: "vk_ttl", ModelBucket: "gpt-4o",
			ReservationID: "tpm-r1", Estimated: 100, Policies: []*aigw.RateLimitPolicy{rlTPM},
		}},
	})
	if err != nil || !t1.Allowed {
		t.Fatalf("ReserveTPM t1: res=%+v err=%v", t1, err)
	}
	tpmCounterKey := t1.TPMReservations[0].CounterKey
	tpmReceiptKey := t1.TPMReservations[0].ReceiptKey
	if ttl := rs.TTL(tpmReceiptKey); ttl <= 19*time.Minute || ttl > 20*time.Minute {
		t.Fatalf("RESERVED TPM receipt TTL = %v, want ~20m", ttl)
	}
	if ttl := rs.TTL(tpmCounterKey); ttl <= 170*time.Second || ttl > 180*time.Second {
		t.Fatalf("TPM counter TTL = %v, want ~180s", ttl)
	}

	rs2 := redistest.New(t)
	eng2, err := NewEngine(&config.RedisConfig{
		Address:            rs2.Addr(),
		OperationTimeout:   config.Duration(200 * time.Millisecond),
		TerminalReceiptTTL: config.Duration(45 * time.Second),
	}, stats.NewRegistry())
	if err != nil {
		t.Fatalf("NewEngine eng2: %v", err)
	}
	defer eng2.Close()
	eng2.redis.now = func() time.Time { return fixedNow }

	// Verify clamping next < 0 to 0 on TPM settle preserves the counter TTL.
	tClamp, err := eng2.AcquireStage2(ctx, Stage2Request{
		TPM: []TPMBucketRequest{{
			Layer: LayerKey, Subject: "vk_clamp", ModelBucket: "gpt-4o",
			ReservationID: "tpm-clamp", Estimated: 100, Policies: []*aigw.RateLimitPolicy{rlTPM},
		}},
	})
	if err != nil || !tClamp.Allowed {
		t.Fatalf("ReserveTPM tClamp: res=%+v err=%v", tClamp, err)
	}
	rs2.Set(tClamp.TPMReservations[0].CounterKey, "10") // preserves existing exp in redistest
	if err := eng2.FinalizeBatch(ctx, nil, tClamp.TPMReservations, nil, QuotaSettled, 0, 0); err != nil {
		t.Fatalf("FinalizeBatch clamp TPM: %v", err)
	}
	if got := rs2.Get(tClamp.TPMReservations[0].CounterKey); got != 0 {
		t.Fatalf("clamped TPM counter = %d, want 0", got)
	}
	if ttl := rs2.TTL(tClamp.TPMReservations[0].CounterKey); ttl <= 0 {
		t.Fatalf("clamped TPM counter lost TTL: %v", ttl)
	}

	// Settle t1 on rs after counter expired -> MUST NOT resurrect expired TPM minute bucket!
	rs.DeleteKey(tpmCounterKey)
	if err := eng.FinalizeBatch(ctx, nil, t1.TPMReservations, nil, QuotaSettled, 60, 0); err != nil {
		t.Fatalf("FinalizeBatch expired TPM counter: %v", err)
	}
	if rs.Exists(tpmCounterKey) {
		t.Fatalf("settling against an expired TPM bucket resurrected %s without TTL!", tpmCounterKey)
	}
	if st := rs.HashField(tpmReceiptKey, "state"); st != "SETTLED" {
		t.Fatalf("TPM receipt state = %q, want SETTLED", st)
	}
	if ttl := rs.TTL(tpmReceiptKey); ttl <= 0 || ttl > 45*time.Second {
		t.Fatalf("SETTLED TPM receipt TTL = %v, want (0, 45s]", ttl)
	}

	// Also verify ReleaseTPM against expired bucket does not resurrect counter & shrinks receipt TTL.
	t2, err := eng.AcquireStage2(ctx, Stage2Request{
		TPM: []TPMBucketRequest{{
			Layer: LayerKey, Subject: "vk_ttl2", ModelBucket: "gpt-4o",
			ReservationID: "tpm-r2", Estimated: 80, Policies: []*aigw.RateLimitPolicy{rlTPM},
		}},
	})
	if err != nil || !t2.Allowed {
		t.Fatalf("ReserveTPM t2: res=%+v err=%v", t2, err)
	}
	rs.DeleteKey(t2.TPMReservations[0].CounterKey)
	if err := eng.FinalizeBatch(ctx, nil, t2.TPMReservations, nil, QuotaReleased, 0, 0); err != nil {
		t.Fatalf("ReleaseBatch expired TPM counter: %v", err)
	}
	if rs.Exists(t2.TPMReservations[0].CounterKey) {
		t.Fatalf("releasing against an expired TPM bucket resurrected counter!")
	}
	if ttl := rs.TTL(t2.TPMReservations[0].ReceiptKey); ttl <= 0 || ttl > 45*time.Second {
		t.Fatalf("RELEASED TPM receipt TTL = %v, want (0, 45s]", ttl)
	}

	// 2. Default Quota receipt TTL is 1h (not 7d), and SETTLED / RELEASED / UNKNOWN shrink to 45s.
	qPol := &aigw.QuotaPolicy{
		Name:           "quota/ttl_test",
		Period:         aigw.PeriodDaily,
		Timezone:       "UTC",
		Unit:           aigw.UnitTokens,
		HardLimit:      1000,
		MaxReservation: 500,
		FailureMode:    aigw.FailClosed,
	}
	qRes := func(resID string, est int64) *Stage2Result {
		r, err := eng2.AcquireStage2(ctx, Stage2Request{
			Quotas: []QuotaLedgerRequest{{
				Layer: LayerTeam, StableID: "team_ttl", ReservationID: resID,
				Unit: aigw.UnitTokens, Period: aigw.PeriodDaily, Timezone: "UTC",
				Estimated: est, Now: fixedNow, Policies: []*aigw.QuotaPolicy{qPol},
			}},
		})
		if err != nil || !r.Allowed {
			t.Fatalf("ReserveQuota %s: res=%+v err=%v", resID, r, err)
		}
		return r
	}

	q1 := qRes("q-settle", 100)
	if ttl := rs2.TTL(q1.QuotaReservations[0].ReceiptKey); ttl <= 59*time.Minute || ttl > time.Hour {
		t.Fatalf("default RESERVED quota receipt TTL = %v, want ~1h", ttl)
	}
	if ttl := rs2.TTL(q1.QuotaReservations[0].LedgerKey); ttl <= 0 {
		t.Fatalf("daily quota ledger TTL = %v, want > 0", ttl)
	}
	if err := eng2.FinalizeBatch(ctx, nil, nil, q1.QuotaReservations, QuotaSettled, 40, 0); err != nil {
		t.Fatal(err)
	}
	if ttl := rs2.TTL(q1.QuotaReservations[0].ReceiptKey); ttl <= 0 || ttl > 45*time.Second {
		t.Fatalf("SETTLED quota receipt TTL = %v, want (0, 45s]", ttl)
	}
	if ttl := rs2.TTL(q1.QuotaReservations[0].LedgerKey); ttl <= 0 {
		t.Fatalf("daily quota ledger TTL lost after settle: %v", ttl)
	}

	q2 := qRes("q-release", 100)
	if err := eng2.FinalizeBatch(ctx, nil, nil, q2.QuotaReservations, QuotaReleased, 0, 0); err != nil {
		t.Fatal(err)
	}
	if ttl := rs2.TTL(q2.QuotaReservations[0].ReceiptKey); ttl <= 0 || ttl > 45*time.Second {
		t.Fatalf("RELEASED quota receipt TTL = %v, want (0, 45s]", ttl)
	}

	q3 := qRes("q-unknown", 100)
	if err := eng2.FinalizeBatch(ctx, nil, nil, q3.QuotaReservations, QuotaUnknown, 0, 0); err != nil {
		t.Fatal(err)
	}
	if ttl := rs2.TTL(q3.QuotaReservations[0].ReceiptKey); ttl <= 0 || ttl > 45*time.Second {
		t.Fatalf("UNKNOWN quota receipt TTL = %v, want (0, 45s]", ttl)
	}

	// 3. Quota ledger clamp (next < 0 -> 0) preserves ledger TTL & expired ledger is not resurrected.
	qClamp := qRes("q-clamp", 100)
	rs2.Set(qClamp.QuotaReservations[0].LedgerKey, "20") // simulate smaller counter so delta < -20 clamps to 0
	if err := eng2.FinalizeBatch(ctx, nil, nil, qClamp.QuotaReservations, QuotaSettled, 0, 0); err != nil {
		t.Fatalf("FinalizeBatch clamp Quota: %v", err)
	}
	if got := rs2.Get(qClamp.QuotaReservations[0].LedgerKey); got != 0 {
		t.Fatalf("clamped quota ledger = %d, want 0", got)
	}
	if ttl := rs2.TTL(qClamp.QuotaReservations[0].LedgerKey); ttl <= 0 {
		t.Fatalf("clamped quota ledger lost TTL: %v", ttl)
	}

	qExpired := qRes("q-expired-ledger", 100)
	qExpiredKey := qExpired.QuotaReservations[0].LedgerKey
	rs2.DeleteKey(qExpiredKey)
	if err := eng2.FinalizeBatch(ctx, nil, nil, qExpired.QuotaReservations, QuotaSettled, 150, 0); err != nil {
		t.Fatalf("FinalizeBatch expired quota ledger: %v", err)
	}
	if rs2.Exists(qExpiredKey) {
		t.Fatalf("settling against an expired quota ledger resurrected %s without TTL!", qExpiredKey)
	}
	if ttl := rs2.TTL(qExpired.QuotaReservations[0].ReceiptKey); ttl <= 0 || ttl > 45*time.Second {
		t.Fatalf("SETTLED quota receipt TTL after expired ledger = %v, want (0, 45s]", ttl)
	}

	qExpiredRel := qRes("q-expired-ledger-rel", 100)
	rs2.DeleteKey(qExpiredRel.QuotaReservations[0].LedgerKey)
	if err := eng2.FinalizeBatch(ctx, nil, nil, qExpiredRel.QuotaReservations, QuotaReleased, 0, 0); err != nil {
		t.Fatalf("ReleaseBatch expired quota ledger: %v", err)
	}
	if rs2.Exists(qExpiredRel.QuotaReservations[0].LedgerKey) {
		t.Fatalf("releasing against an expired quota ledger resurrected ledger key!")
	}
}

func TestReceiptMissingMetricDistinguishesExpiredFromIdempotent(t *testing.T) {
	rs := redistest.New(t)
	reg := stats.NewRegistry()
	eng, err := NewEngine(&config.RedisConfig{
		Address:            rs.Addr(),
		OperationTimeout:   config.Duration(200 * time.Millisecond),
		ReceiptTTL:         config.Duration(time.Hour),
		TerminalReceiptTTL: config.Duration(60 * time.Second),
	}, reg)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()

	ctx := context.Background()
	fixedNow := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	eng.redis.now = func() time.Time { return fixedNow }

	tpmLimit := uint64(500)
	rlTPM := &aigw.RateLimitPolicy{
		Name:        "ratelimit/tpm_miss",
		TPM:         &tpmLimit,
		FailureMode: aigw.FailClosed,
		Backend:     aigw.BackendRedis,
	}
	qPol := &aigw.QuotaPolicy{
		Name:           "quota/miss",
		Period:         aigw.PeriodDaily,
		Timezone:       "UTC",
		Unit:           aigw.UnitTokens,
		HardLimit:      1000,
		MaxReservation: 500,
		FailureMode:    aigw.FailClosed,
	}

	// Normal settle + duplicate idempotent settle must NOT increment receipt_missing_total.
	s1, err := eng.AcquireStage2(ctx, Stage2Request{
		TPM: []TPMBucketRequest{{
			Layer: LayerKey, Subject: "vk_m1", ReservationID: "m-1", Estimated: 50, Policies: []*aigw.RateLimitPolicy{rlTPM},
		}},
		Quotas: []QuotaLedgerRequest{{
			Layer: LayerTeam, StableID: "team_m1", ReservationID: "m-1",
			Unit: aigw.UnitTokens, Period: aigw.PeriodDaily, Timezone: "UTC",
			Estimated: 50, Now: fixedNow, Policies: []*aigw.QuotaPolicy{qPol},
		}},
	})
	if err != nil || !s1.Allowed {
		t.Fatalf("AcquireStage2 s1: res=%+v err=%v", s1, err)
	}
	if err := eng.FinalizeBatch(ctx, nil, s1.TPMReservations, s1.QuotaReservations, QuotaSettled, 25, 0); err != nil {
		t.Fatal(err)
	}
	if err := eng.FinalizeBatch(ctx, nil, s1.TPMReservations, s1.QuotaReservations, QuotaSettled, 25, 0); err != nil {
		t.Fatal(err)
	}
	if got := metricVal(t, reg, "aigw.policy_receipt_missing_total.quota.settled"); got != 0 {
		t.Fatalf("duplicate idempotent quota settle incremented missing metric: %v", got)
	}
	if got := metricVal(t, reg, "aigw.policy_receipt_missing_total.tpm.settled"); got != 0 {
		t.Fatalf("duplicate idempotent tpm settle incremented missing metric: %v", got)
	}

	// Expired/missing receipts before FinalizeBatch MUST increment receipt_missing_total per kind & state.
	s2, err := eng.AcquireStage2(ctx, Stage2Request{
		TPM: []TPMBucketRequest{{
			Layer: LayerKey, Subject: "vk_m2", ReservationID: "m-2", Estimated: 50, Policies: []*aigw.RateLimitPolicy{rlTPM},
		}},
		Quotas: []QuotaLedgerRequest{{
			Layer: LayerTeam, StableID: "team_m2", ReservationID: "m-2",
			Unit: aigw.UnitTokens, Period: aigw.PeriodDaily, Timezone: "UTC",
			Estimated: 50, Now: fixedNow, Policies: []*aigw.QuotaPolicy{qPol},
		}},
	})
	if err != nil || !s2.Allowed {
		t.Fatalf("AcquireStage2 s2: res=%+v err=%v", s2, err)
	}
	rs.DeleteKey(s2.TPMReservations[0].ReceiptKey)
	rs.DeleteKey(s2.QuotaReservations[0].ReceiptKey)
	if err := eng.FinalizeBatch(ctx, nil, s2.TPMReservations, s2.QuotaReservations, QuotaReleased, 0, 0); err != nil {
		t.Fatal(err)
	}
	if got := metricVal(t, reg, "aigw.policy_receipt_missing_total.quota.released"); got != 1 {
		t.Fatalf("quota.released missing metric = %v, want 1", got)
	}
	if got := metricVal(t, reg, "aigw.policy_receipt_missing_total.tpm.released"); got != 1 {
		t.Fatalf("tpm.released missing metric = %v, want 1", got)
	}

	// Also verify missing receipt on QuotaUnknown & QuotaSettled.
	if err := eng.FinalizeBatch(ctx, nil, nil, s2.QuotaReservations, QuotaUnknown, 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := eng.FinalizeBatch(ctx, nil, s2.TPMReservations, s2.QuotaReservations, QuotaSettled, 10, 0); err != nil {
		t.Fatal(err)
	}
	if got := metricVal(t, reg, "aigw.policy_receipt_missing_total.quota.unknown"); got != 1 {
		t.Fatalf("quota.unknown missing metric = %v, want 1", got)
	}
	if got := metricVal(t, reg, "aigw.policy_receipt_missing_total.quota.settled"); got != 1 {
		t.Fatalf("quota.settled missing metric = %v, want 1", got)
	}
	if got := metricVal(t, reg, "aigw.policy_receipt_missing_total.tpm.settled"); got != 1 {
		t.Fatalf("tpm.settled missing metric = %v, want 1", got)
	}
}

func TestLuaScriptsPreserveCounterTTLAndShrinkReceipts(t *testing.T) {
	for name, script := range map[string]string{
		"luaSettleTPM":        luaSettleTPM,
		"luaReleaseTPM":       luaReleaseTPM,
		"luaSettleQuota":      luaSettleQuota,
		"luaReleaseQuota":     luaReleaseQuota,
		"luaMarkQuotaUnknown": luaMarkQuotaUnknown,
	} {
		if contains := (len(script) > 0 && containsStr(script, "redis.call('SET', KEYS[1], '0')")); contains {
			t.Fatalf("%s uses bare SET KEYS[1] '0' which wipes TTL", name)
		}
		if !containsStr(script, "redis.call('EXPIRE', KEYS[2]") {
			t.Fatalf("%s missing terminal EXPIRE on KEYS[2]", name)
		}
		if !containsStr(script, "return -1") {
			t.Fatalf("%s missing -1 return for missing receipt", name)
		}
		if name != "luaMarkQuotaUnknown" && !containsStr(script, "redis.call('EXISTS', KEYS[1]) == 1") {
			t.Fatalf("%s missing EXISTS guard on KEYS[1]", name)
		}
	}
}

func containsStr(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && indexOf(s, sub) >= 0)
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
