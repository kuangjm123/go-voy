package policy

import (
	"context"
	"errors"
	"fmt"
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
	fixedNow := time.Date(2026, 12, 12, 15, 59, 50, 0, time.UTC)
	eng.redis.now = func() time.Time { return fixedNow }

	// 1. QPM enforcement
	qpmLimit := uint64(2)
	rl := &aigw.RateLimitPolicy{
		Name:        "ratelimit/test",
		Scope:       aigw.ScopeKey,
		QPM:         &qpmLimit,
		FailureMode: aigw.FailClosed,
		Backend:     aigw.BackendRedis,
	}
	for i := 0; i < 2; i++ {
		ok, _, err := eng.CheckQPM(ctx, rl, "vk_1")
		if err != nil || !ok {
			t.Fatalf("CheckQPM %d = %v, err=%v", i, ok, err)
		}
	}
	if ok, retryAfter, err := eng.CheckQPM(ctx, rl, "vk_1"); err != nil || ok || retryAfter <= 0 {
		t.Fatalf("expected 3rd QPM rejected with retryAfter > 0, got ok=%v retry=%v err=%v", ok, retryAfter, err)
	}

	// 2. Concurrency lease: TTL expiry & unique token release
	concLimit := uint32(1)
	rlConc := &aigw.RateLimitPolicy{
		Name:        "ratelimit/conc",
		Scope:       aigw.ScopeTeam,
		Concurrency: &concLimit,
		FailureMode: aigw.FailClosed,
		Backend:     aigw.BackendRedis,
	}
	lease1, ok, err := eng.AcquireConcurrency(ctx, rlConc, "team_1", 50*time.Millisecond)
	if err != nil || !ok {
		t.Fatalf("AcquireConcurrency 1: ok=%v err=%v", ok, err)
	}
	if _, ok2, err := eng.AcquireConcurrency(ctx, rlConc, "team_1", 50*time.Millisecond); err != nil || ok2 {
		t.Fatalf("expected 2nd concurrent acquire rejected")
	}
	// Advance time past lease1 TTL -> lease2 succeeds; releasing stale lease1 must NOT delete lease2!
	fixedNow = fixedNow.Add(60 * time.Millisecond)
	lease2, ok, err := eng.AcquireConcurrency(ctx, rlConc, "team_1", 5*time.Second)
	if err != nil || !ok {
		t.Fatalf("AcquireConcurrency after TTL expiry: ok=%v err=%v", ok, err)
	}
	if err := eng.ReleaseConcurrency(ctx, lease1); err != nil {
		t.Fatal(err)
	}
	if rs.ZCard("aigw:conc:ratelimit/conc:team_1") != 1 {
		t.Fatalf("releasing stale lease1 deleted active lease2!")
	}
	if err := eng.ReleaseConcurrency(ctx, lease2); err != nil {
		t.Fatal(err)
	}
	if rs.ZCard("aigw:conc:ratelimit/conc:team_1") != 0 {
		t.Fatalf("expected 0 active leases after releasing lease2")
	}

	// 3. TPM reserve, settle (refunds difference), idempotency
	tpmLimit := uint64(100)
	rlTPM := &aigw.RateLimitPolicy{
		Name:        "ratelimit/tpm",
		Scope:       aigw.ScopeKey,
		TPM:         &tpmLimit,
		FailureMode: aigw.FailClosed,
		Backend:     aigw.BackendRedis,
	}
	tpmRes, ok, _, err := eng.ReserveTPM(ctx, rlTPM, "vk_1", "res-1", 80)
	if err != nil || !ok {
		t.Fatalf("ReserveTPM: ok=%v err=%v", ok, err)
	}
	if _, ok2, _, _ := eng.ReserveTPM(ctx, rlTPM, "vk_1", "res-2", 30); ok2 {
		t.Fatal("expected res-2 to exceed TPM limit (80+30 > 100)")
	}
	// Settle res-1 at actual=30 -> refunds 50 -> res-2 (30) now fits!
	if err := eng.SettleTPM(ctx, tpmRes, 30); err != nil {
		t.Fatal(err)
	}
	// Duplicate Settle must be a no-op.
	if err := eng.SettleTPM(ctx, tpmRes, 10); err != nil {
		t.Fatal(err)
	}
	if _, ok2, _, err := eng.ReserveTPM(ctx, rlTPM, "vk_1", "res-2", 30); err != nil || !ok2 {
		t.Fatalf("expected res-2 to succeed after TPM settle refund: ok=%v err=%v", ok2, err)
	}

	// 4. Quota timezone alignment + SETTLED / RELEASED / UNKNOWN state machine
	soft := uint64(400)
	qPol := &aigw.QuotaPolicy{
		Name:           "quota/shanghai",
		Period:         aigw.PeriodDaily,
		Timezone:       "Asia/Shanghai", // UTC+8: 15:59:50 UTC is 23:59:50 on 2026-12-12
		Unit:           aigw.UnitTokens,
		HardLimit:      1000,
		SoftLimit:      &soft,
		MaxReservation: 500,
		FailureMode:    aigw.FailClosed,
	}
	qRes1, ok, err := eng.ReserveQuota(ctx, qPol, "team_1", "q-1", 450, fixedNow)
	if err != nil || !ok || !qRes1.SoftBreached {
		t.Fatalf("ReserveQuota q-1: res=%+v ok=%v err=%v", qRes1, ok, err)
	}
	if qRes1.PeriodKey != "2026-12-12" {
		t.Fatalf("PeriodKey = %q, want 2026-12-12 in Asia/Shanghai", qRes1.PeriodKey)
	}
	// Settle at 200 -> counter drops from 450 to 200.
	if err := eng.SettleQuota(ctx, qRes1, 200); err != nil {
		t.Fatal(err)
	}
	cKey := fmt.Sprintf("aigw:quota:{%s:%s}:%s", qPol.Name, "team_1", qRes1.PeriodKey)
	if got := rs.Get(cKey); got != 200 {
		t.Fatalf("quota counter after settle = %d, want 200", got)
	}

	// Reserve q-2 (300) then MarkQuotaUnknown -> stays 500 (never refunds!)
	qRes2, ok, err := eng.ReserveQuota(ctx, qPol, "team_1", "q-2", 300, fixedNow)
	if err != nil || !ok {
		t.Fatalf("ReserveQuota q-2: ok=%v err=%v", ok, err)
	}
	if err := eng.MarkQuotaUnknown(ctx, qRes2); err != nil {
		t.Fatal(err)
	}
	if err := eng.ReleaseQuota(ctx, qRes2); err != nil {
		t.Fatal(err)
	}
	if got := rs.Get(cKey); got != 500 {
		t.Fatalf("UNKNOWN quota must not be refunded: counter=%d, want 500", got)
	}
	if st := rs.HashField(fmt.Sprintf("aigw:quota:res:{%s:%s}:q-2", qPol.Name, "team_1"), "state"); st != "UNKNOWN" {
		t.Fatalf("q-2 state = %q, want UNKNOWN", st)
	}

	// Reserve q-3 (100) then ReleaseQuota -> refunds 100 back to 500.
	qRes3, ok, err := eng.ReserveQuota(ctx, qPol, "team_1", "q-3", 100, fixedNow)
	if err != nil || !ok {
		t.Fatal(err)
	}
	if err := eng.ReleaseQuota(ctx, qRes3); err != nil {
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

	qpm := uint64(10)
	closedPol := &aigw.RateLimitPolicy{
		Name:        "ratelimit/closed",
		Scope:       aigw.ScopeKey,
		QPM:         &qpm,
		FailureMode: aigw.FailClosed,
		Backend:     aigw.BackendRedis,
	}
	openPol := &aigw.RateLimitPolicy{
		Name:        "ratelimit/open",
		Scope:       aigw.ScopeKey,
		QPM:         &qpm,
		FailureMode: aigw.FailOpen,
		Backend:     aigw.BackendRedis,
	}

	if _, _, err := eng.CheckQPM(context.Background(), closedPol, "k1"); !errors.Is(err, ErrBackendUnavailable) {
		t.Fatalf("expected ErrBackendUnavailable for FailClosed, got %v", err)
	}
	allowed, _, err := eng.CheckQPM(context.Background(), openPol, "k1")
	if err != nil || !allowed {
		t.Fatalf("expected FailOpen to allow request, got allowed=%v err=%v", allowed, err)
	}
	if got := metricVal(t, reg, "redis.policy_error_total.qpm"); got != 2 {
		t.Fatalf("redis.policy_error_total.qpm = %v, want 2", got)
	}
	if got := metricVal(t, reg, "aigw.policy_fail_open_total.qpm"); got != 1 {
		t.Fatalf("aigw.policy_fail_open_total.qpm = %v, want 1", got)
	}
}
