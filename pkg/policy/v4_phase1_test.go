package policy

import (
	"context"
	"testing"
	"time"

	"go-voy/pkg/aigw"
	"go-voy/pkg/config"
	"go-voy/pkg/policy/redistest"
	"go-voy/pkg/stats"
)

func TestPhase1GCRAAndShadowAndRollback(t *testing.T) {
	rs := redistest.New(t)
	eng, err := NewEngine(&config.RedisConfig{
		Address:          rs.Addr(),
		OperationTimeout: config.Duration(200 * time.Millisecond),
	}, stats.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	fixedNow := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	eng.redis.now = func() time.Time { return fixedNow }
	ctx := context.Background()

	// 1. VK GCRA with burst=2, qpm=60 (emission=1000ms)
	qpm := uint64(60)
	burst := uint64(2)
	vkPol := &aigw.RateLimitPolicy{
		Name:            "ratelimit/vk_qpm",
		QPM:             &qpm,
		Burst:           &burst,
		FailureMode:     aigw.FailClosed,
		Backend:         aigw.BackendRedis,
		EnforcementMode: aigw.EnforcementEnforce,
	}
	r1, err := eng.CheckGCRA(ctx, GCRACheckRequest{Layer: LayerKey, Subject: "vk_abc", Policy: vkPol})
	if err != nil || !r1.Allowed || r1.Remaining != 1 {
		t.Fatalf("req1: res=%+v err=%v", r1, err)
	}
	r2, err := eng.CheckGCRA(ctx, GCRACheckRequest{Layer: LayerKey, Subject: "vk_abc", Policy: vkPol})
	if err != nil || !r2.Allowed || r2.Remaining != 0 {
		t.Fatalf("req2: res=%+v err=%v", r2, err)
	}
	r3, err := eng.CheckGCRA(ctx, GCRACheckRequest{Layer: LayerKey, Subject: "vk_abc", Policy: vkPol})
	if err != nil || r3.Allowed || r3.RetryAfter <= 0 {
		t.Fatalf("req3 expected reject with retryAfter>0: res=%+v err=%v", r3, err)
	}

	// VK rollback MUST be a no-op!
	if err := eng.RollbackGCRA(ctx, r2); err != nil {
		t.Fatal(err)
	}
	r4, err := eng.CheckGCRA(ctx, GCRACheckRequest{Layer: LayerKey, Subject: "vk_abc", Policy: vkPol})
	if err != nil || r4.Allowed {
		t.Fatalf("VK bucket must NEVER be rolled back; expected reject, got %+v", r4)
	}

	// 2. Route GCRA rollback clamped at nowMs
	rtPol := &aigw.RateLimitPolicy{
		Name:            "ratelimit/rt_qpm",
		QPM:             &qpm,
		Burst:           &burst,
		FailureMode:     aigw.FailClosed,
		Backend:         aigw.BackendRedis,
		EnforcementMode: aigw.EnforcementEnforce,
	}
	rr1, _ := eng.CheckGCRA(ctx, GCRACheckRequest{Layer: LayerRoute, Subject: "chat", Policy: rtPol})
	rr2, _ := eng.CheckGCRA(ctx, GCRACheckRequest{Layer: LayerRoute, Subject: "chat", Policy: rtPol})
	if !rr1.Allowed || !rr2.Allowed {
		t.Fatalf("expected 2 route requests allowed")
	}
	rr3, _ := eng.CheckGCRA(ctx, GCRACheckRequest{Layer: LayerRoute, Subject: "chat", Policy: rtPol})
	if rr3.Allowed {
		t.Fatalf("expected 3rd route request rejected before rollback")
	}
	// Roll back 1 token -> 3rd request now fits!
	if err := eng.RollbackGCRA(ctx, rr2); err != nil {
		t.Fatal(err)
	}
	rr4, _ := eng.CheckGCRA(ctx, GCRACheckRequest{Layer: LayerRoute, Subject: "chat", Policy: rtPol})
	if !rr4.Allowed {
		t.Fatalf("expected route request allowed after rollback, got %+v", rr4)
	}
	// Extra rollbacks must clamp at nowMs (never grant extra burst > 2).
	_ = eng.RollbackGCRA(ctx, rr1)
	_ = eng.RollbackGCRA(ctx, rr2)
	_ = eng.RollbackGCRA(ctx, rr4)
	_ = eng.RollbackGCRA(ctx, rr4)
	if ok1, _ := eng.CheckGCRA(ctx, GCRACheckRequest{Layer: LayerRoute, Subject: "chat", Policy: rtPol}); !ok1.Allowed {
		t.Fatal("expected 1st after clamped rollback allowed")
	}
	if ok2, _ := eng.CheckGCRA(ctx, GCRACheckRequest{Layer: LayerRoute, Subject: "chat", Policy: rtPol}); !ok2.Allowed {
		t.Fatal("expected 2nd after clamped rollback allowed")
	}
	if ok3, _ := eng.CheckGCRA(ctx, GCRACheckRequest{Layer: LayerRoute, Subject: "chat", Policy: rtPol}); ok3.Allowed {
		t.Fatal("rollback must clamp at nowMs and never create phantom burst")
	}

	// 3. Shadow GCRA MUST NOT advance TAT on would-reject requests
	b1 := uint64(1)
	shadowPol := &aigw.RateLimitPolicy{
		Name:            "ratelimit/shadow_qpm",
		QPM:             &qpm,
		Burst:           &b1,
		FailureMode:     aigw.FailClosed,
		Backend:         aigw.BackendRedis,
		EnforcementMode: aigw.EnforcementShadow,
	}
	s1, err := eng.CheckGCRA(ctx, GCRACheckRequest{Layer: LayerKey, Subject: "vk_sh", Policy: shadowPol})
	if err != nil || !s1.Allowed || s1.ShadowBreached {
		t.Fatalf("shadow req1 expected allowed without breach: %+v err=%v", s1, err)
	}
	// Hammer 10 consecutive requests at t=0: all allowed, all shadowBreached, TAT MUST stay at t+1000ms!
	for i := 0; i < 10; i++ {
		sr, err := eng.CheckGCRA(ctx, GCRACheckRequest{Layer: LayerKey, Subject: "vk_sh", Policy: shadowPol})
		if err != nil || !sr.Allowed || !sr.ShadowBreached {
			t.Fatalf("shadow burst %d expected allowed+shadowBreached, got %+v err=%v", i, sr, err)
		}
	}
	// Advance clock by 1000ms (1 emission interval): next request MUST NOT be shadow-breached!
	fixedNow = fixedNow.Add(1000 * time.Millisecond)
	sNext, err := eng.CheckGCRA(ctx, GCRACheckRequest{Layer: LayerKey, Subject: "vk_sh", Policy: shadowPol})
	if err != nil || !sNext.Allowed || sNext.ShadowBreached {
		t.Fatalf("shadow TAT leaked forward on would-reject requests! got %+v", sNext)
	}
}

func TestPhase1Stage2MultiThresholdTruncationAndCompensation(t *testing.T) {
	rs := redistest.New(t)
	eng, err := NewEngineWithOptions(&config.RedisConfig{
		Address:          rs.Addr(),
		OperationTimeout: config.Duration(200 * time.Millisecond),
	}, stats.NewRegistry(), EngineOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	fixedNow := time.Date(2026, 12, 12, 15, 50, 0, 0, time.UTC) // Asia/Shanghai = 2026-12-12 23:50:00
	eng.redis.now = func() time.Time { return fixedNow }
	ctx := context.Background()

	// Concurrency: ENFORCE limit=2 + SHADOW limit=1 on same ZSET key (NO policyName!).
	cEnforce := uint32(2)
	cShadow := uint32(1)
	concEnforcePol := &aigw.RateLimitPolicy{Name: "ratelimit/c_enforce", Concurrency: &cEnforce, FailureMode: aigw.FailClosed, Backend: aigw.BackendRedis, EnforcementMode: aigw.EnforcementEnforce}
	concShadowPol := &aigw.RateLimitPolicy{Name: "ratelimit/c_shadow", Concurrency: &cShadow, FailureMode: aigw.FailClosed, Backend: aigw.BackendRedis, EnforcementMode: aigw.EnforcementShadow}

	// Quota: ENFORCE hard=1000, SHADOW hard=500 -> SHADOW must NOT participate in truncation!
	soft := uint64(800)
	qEnforce := &aigw.QuotaPolicy{Name: "quota/t_enforce", Period: aigw.PeriodDaily, Timezone: "Asia/Shanghai", Unit: aigw.UnitMicros, Currency: "USD", HardLimit: 1000, SoftLimit: &soft, MaxReservation: 900, FailureMode: aigw.FailClosed, EnforcementMode: aigw.EnforcementEnforce}
	qShadow := &aigw.QuotaPolicy{Name: "quota/t_shadow", Period: aigw.PeriodDaily, Timezone: "Asia/Shanghai", Unit: aigw.UnitMicros, Currency: "USD", HardLimit: 500, MaxReservation: 900, FailureMode: aigw.FailClosed, EnforcementMode: aigw.EnforcementShadow}

	// Request 1: estimated 900 <= 1000 (allowed, soft breached >= 800, shadow breached > 500)
	res1, err := eng.AcquireStage2(ctx, Stage2Request{
		Concurrency: []ConcurrencyBucketRequest{{
			Layer: LayerTeam, Subject: "team_1", TTL: 60 * time.Second,
			Policies: []*aigw.RateLimitPolicy{concEnforcePol, concShadowPol},
		}},
		Quotas: []QuotaLedgerRequest{{
			Layer: LayerTeam, StableID: "team_1", ReservationID: "r1",
			Unit: aigw.UnitMicros, Currency: "USD", Period: aigw.PeriodDaily, Timezone: "Asia/Shanghai",
			Estimated: 900, Now: fixedNow,
			Policies: []*aigw.QuotaPolicy{qEnforce, qShadow},
		}},
	})
	if err != nil || !res1.Allowed || !res1.SoftBreached {
		t.Fatalf("req1 failed: res=%+v err=%v", res1, err)
	}
	if len(res1.QuotaReservations) != 1 || res1.QuotaReservations[0].Estimated != 900 {
		t.Fatalf("expected full 900 reservation (shadow must not truncate!), got %+v", res1.QuotaReservations)
	}
	// Verify Redis keys omit policyName and include currency/period/tz!
	wantConcKey := "aigw:conc:{t:team_1}"
	wantQuotaKey := "aigw:quota:{t:team_1}:micros:USD:daily:Asia_Shanghai:2026-12-12"
	if rs.ZCard(wantConcKey) != 1 {
		t.Fatalf("expected 1 entry in %s, got %d", wantConcKey, rs.ZCard(wantConcKey))
	}
	if rs.Get(wantQuotaKey) != 900 {
		t.Fatalf("expected 900 in %s, got %d", wantQuotaKey, rs.Get(wantQuotaKey))
	}

	// Verify RenewConcurrency updates ZSET score!
	origScore, ok := rs.ZScore(wantConcKey, res1.ConcLeases[0].Token)
	if !ok {
		t.Fatal("missing lease token in zset")
	}
	fixedNow = fixedNow.Add(35 * time.Second)
	if err := eng.RenewConcurrency(ctx, res1.ConcLeases[0]); err != nil {
		t.Fatal(err)
	}
	newScore, _ := rs.ZScore(wantConcKey, res1.ConcLeases[0].Token)
	if newScore <= origScore {
		t.Fatalf("RenewConcurrency did not advance expiration score: orig=%d new=%d", origScore, newScore)
	}

	// Request 2: current total = 900, estimated=500 -> remaining=100 -> TRUNCATED reservation to 100!
	res2, err := eng.AcquireStage2(ctx, Stage2Request{
		Concurrency: []ConcurrencyBucketRequest{{
			Layer: LayerTeam, Subject: "team_1", TTL: 60 * time.Second,
			Policies: []*aigw.RateLimitPolicy{concEnforcePol, concShadowPol},
		}},
		Quotas: []QuotaLedgerRequest{{
			Layer: LayerTeam, StableID: "team_1", ReservationID: "r2",
			Unit: aigw.UnitMicros, Currency: "USD", Period: aigw.PeriodDaily, Timezone: "Asia/Shanghai",
			Estimated: 500, Now: fixedNow,
			Policies: []*aigw.QuotaPolicy{qEnforce, qShadow},
		}},
	})
	if err != nil || !res2.Allowed {
		t.Fatalf("req2 expected truncated allow, got res=%+v err=%v", res2, err)
	}
	if res2.QuotaReservations[0].Estimated != 100 {
		t.Fatalf("expected truncated reservation=100, got %d", res2.QuotaReservations[0].Estimated)
	}
	if len(res2.ShadowBreaches) < 2 {
		t.Fatalf("expected both conc and quota shadow breaches, got %v", res2.ShadowBreaches)
	}

	// Request 3: total is now 1000 == hardLimit. Concurrency for VK would succeed,
	// but Team Quota rejects -> Stage 2 MUST compensate and roll back the VK concurrency lease!
	vkConcLim := uint32(5)
	vkConcPol := &aigw.RateLimitPolicy{Name: "ratelimit/vk_c", Concurrency: &vkConcLim, FailureMode: aigw.FailClosed, Backend: aigw.BackendRedis, EnforcementMode: aigw.EnforcementEnforce}
	res3, err := eng.AcquireStage2(ctx, Stage2Request{
		Concurrency: []ConcurrencyBucketRequest{{
			Layer: LayerKey, Subject: "vk_1", TTL: 60 * time.Second,
			Policies: []*aigw.RateLimitPolicy{vkConcPol},
		}},
		Quotas: []QuotaLedgerRequest{{
			Layer: LayerTeam, StableID: "team_1", ReservationID: "r3",
			Unit: aigw.UnitMicros, Currency: "USD", Period: aigw.PeriodDaily, Timezone: "Asia/Shanghai",
			Estimated: 50, Now: fixedNow,
			Policies: []*aigw.QuotaPolicy{qEnforce},
		}},
	})
	if err != nil || res3.Allowed || res3.RejectedKind != "quota" {
		t.Fatalf("req3 expected quota reject, got res=%+v err=%v", res3, err)
	}
	// Verify VK concurrency lease was rolled back!
	if rs.ZCard("aigw:conc:{k:vk_1}") != 0 {
		t.Fatalf("Stage 2 compensation failed: leaked VK concurrency lease in Redis!")
	}

	// Finalize req1 with actualMicros=250 (settlement refunds 650 -> ledger drops from 1000 to 350).
	if err := eng.FinalizeBatch(ctx, res1.ConcLeases, nil, res1.QuotaReservations, QuotaSettled, 0, 250); err != nil {
		t.Fatal(err)
	}
	if rs.Get(wantQuotaKey) != 350 {
		t.Fatalf("expected ledger=350 after settle (900->250 + 100), got %d", rs.Get(wantQuotaKey))
	}
	if rs.ZCard(wantConcKey) != 1 {
		t.Fatalf("expected 1 remaining conc lease (req2), got %d", rs.ZCard(wantConcKey))
	}
}
