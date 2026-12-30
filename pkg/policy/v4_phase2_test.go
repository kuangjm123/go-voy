package policy

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"go-voy/pkg/aigw"
	"go-voy/pkg/config"
	"go-voy/pkg/policy/redistest"
	"go-voy/pkg/stats"
)

func TestPhase2ShortWindowLocalDegradationAndBoundedOverdraft(t *testing.T) {
	rs := redistest.New(t)
	reg := stats.NewRegistry()
	eng, err := NewEngineWithOptions(&config.RedisConfig{
		Address:          rs.Addr(),
		OperationTimeout: config.Duration(50 * time.Millisecond),
	}, reg, EngineOptions{
		ActiveNodes:       4,
		RetryBaseInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// Shut down Redis to trigger outage degradation!
	rs.Close()
	ctx := context.Background()

	// 1. Short-window GCRA with FailOpen degrades to local ceil(limit / active_nodes):
	// qpm=120, burst=8, active_nodes=4 => per-node burst=2!
	qpm := uint64(120)
	burst := uint64(8)
	vkOpen := &aigw.RateLimitPolicy{
		Name: "ratelimit/vk_open", QPM: &qpm, Burst: &burst,
		FailureMode: aigw.FailOpen, Backend: aigw.BackendRedis,
	}
	for i := 0; i < 2; i++ {
		r, err := eng.CheckGCRA(ctx, GCRACheckRequest{Layer: LayerKey, Subject: "vk_deg", Policy: vkOpen})
		if err != nil || !r.Allowed || r.Backend != aigw.BackendLocal || r.Burst != 2 {
			t.Fatalf("degraded req %d expected local allowed with burst=2, got %+v err=%v", i, r, err)
		}
	}
	r3, err := eng.CheckGCRA(ctx, GCRACheckRequest{Layer: LayerKey, Subject: "vk_deg", Policy: vkOpen})
	if err != nil || r3.Allowed {
		t.Fatalf("degraded req 3 must be rejected by local scaled burst=2, got %+v err=%v", r3, err)
	}

	// 2. Stage 2 Concurrency with FailOpen degrades to local ceil(10 / 4) = 3!
	conc := uint32(10)
	cOpen := &aigw.RateLimitPolicy{
		Name: "ratelimit/c_open", Concurrency: &conc,
		FailureMode: aigw.FailOpen, Backend: aigw.BackendRedis,
	}
	var held []*ConcurrencyLease
	for i := 0; i < 3; i++ {
		res, err := eng.AcquireStage2(ctx, Stage2Request{
			Concurrency: []ConcurrencyBucketRequest{{Layer: LayerTeam, Subject: "t_deg", TTL: time.Minute, Policies: []*aigw.RateLimitPolicy{cOpen}}},
		})
		if err != nil || !res.Allowed {
			t.Fatalf("degraded conc %d expected allowed (ceil(10/4)=3), got res=%+v err=%v", i, res, err)
		}
		held = append(held, res.ConcLeases...)
	}
	res4, err := eng.AcquireStage2(ctx, Stage2Request{
		Concurrency: []ConcurrencyBucketRequest{{Layer: LayerTeam, Subject: "t_deg", TTL: time.Minute, Policies: []*aigw.RateLimitPolicy{cOpen}}},
	})
	if err != nil || res4.Allowed || res4.RejectedKind != "concurrency" {
		t.Fatalf("4th degraded conc must be rejected by local ceil(10/4)=3, got res=%+v err=%v", res4, err)
	}
	_ = eng.FinalizeBatch(ctx, held, nil, nil, QuotaReleased, 0, 0)

	// 3. Quota without allow_bounded_overdraft_on_failure -> Fail-Closed (ErrBackendUnavailable)
	now := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	qStrict := &aigw.QuotaPolicy{
		Name: "quota/strict", Period: aigw.PeriodDaily, Timezone: "UTC",
		Unit: aigw.UnitTokens, HardLimit: 1000, MaxReservation: 100,
		FailureMode: aigw.FailClosed,
	}
	if _, err := eng.AcquireStage2(ctx, Stage2Request{
		Quotas: []QuotaLedgerRequest{{
			Layer: LayerTeam, StableID: "t_strict", ReservationID: "qs1",
			Unit: aigw.UnitTokens, Period: aigw.PeriodDaily, Timezone: "UTC",
			Estimated: 10, Now: now, Policies: []*aigw.QuotaPolicy{qStrict},
		}},
	}); !errors.Is(err, ErrBackendUnavailable) {
		t.Fatalf("expected Fail-Closed ErrBackendUnavailable for strict quota, got %v", err)
	}

	// 4. Quota WITH allow_bounded_overdraft_on_failure: total=100, active_nodes=4 -> perNodeBudget=25!
	budget := uint64(100)
	qOverdraft := &aigw.QuotaPolicy{
		Name: "quota/od", Period: aigw.PeriodDaily, Timezone: "UTC",
		Unit: aigw.UnitTokens, HardLimit: 1000, MaxReservation: 100,
		FailureMode: aigw.FailClosed, AllowBoundedOverdraftOnFailure: true, TotalOverdraftBudget: &budget,
	}
	od1, err := eng.AcquireStage2(ctx, Stage2Request{
		Quotas: []QuotaLedgerRequest{{
			Layer: LayerTeam, StableID: "t_od", ReservationID: "od1",
			Unit: aigw.UnitTokens, Period: aigw.PeriodDaily, Timezone: "UTC",
			Estimated: 20, Now: now, Policies: []*aigw.QuotaPolicy{qOverdraft},
		}},
	})
	if err != nil || !od1.Allowed || len(od1.QuotaReservations) != 1 || !od1.QuotaReservations[0].LocalOverdraft {
		t.Fatalf("expected bounded local overdraft allowed (20 <= 25), got res=%+v err=%v", od1, err)
	}
	// Next 10 exceeds perNodeBudget 25 (20+10 > 25) -> rejected as quota!
	od2, err := eng.AcquireStage2(ctx, Stage2Request{
		Quotas: []QuotaLedgerRequest{{
			Layer: LayerTeam, StableID: "t_od", ReservationID: "od2",
			Unit: aigw.UnitTokens, Period: aigw.PeriodDaily, Timezone: "UTC",
			Estimated: 10, Now: now, Policies: []*aigw.QuotaPolicy{qOverdraft},
		}},
	})
	if err != nil || od2.Allowed || od2.RejectedKind != "quota" {
		t.Fatalf("expected bounded overdraft exhausted -> quota reject, got res=%+v err=%v", od2, err)
	}

	// Simulate Redis recovery: point eng.redis at a healthy redistest server, settle od1=15 -> async backfill writes 15 to Redis!
	rsRecovered := redistest.New(t)
	rbRec, err := newRedisBackend(respConfig{Address: rsRecovered.Addr()})
	if err != nil {
		t.Fatal(err)
	}
	_ = eng.redis.Close()
	eng.redis = rbRec

	if err := eng.FinalizeBatch(ctx, nil, nil, od1.QuotaReservations, QuotaSettled, 15, 0); err != nil {
		t.Fatal(err)
	}
	ledgerKey := od1.QuotaReservations[0].LedgerKey
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if rsRecovered.Get(ledgerKey) == 15 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := rsRecovered.Get(ledgerKey); got != 15 {
		t.Fatalf("expected async recovery backfill = 15 in Redis %s, got %d", ledgerKey, got)
	}
}

func TestPhase2CompensationQueueRetryBackoff(t *testing.T) {
	reg := stats.NewRegistry()
	q := newCompensationQueue(5*time.Millisecond, reg.Scope("redis.policy_error_total."))
	defer q.Close()

	var attempts atomic.Int32
	done := make(chan struct{})
	q.Enqueue("test_comp", 4, func(ctx context.Context) error {
		n := attempts.Add(1)
		if n < 3 {
			return errors.New("transient timeout")
		}
		close(done)
		return nil
	})
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("compensation retry queue did not succeed after retries (attempts=%d)", attempts.Load())
	}
	if attempts.Load() != 3 {
		t.Fatalf("attempts = %d, want 3", attempts.Load())
	}
}
