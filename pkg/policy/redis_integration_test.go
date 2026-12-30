//go:build integration

package policy_test

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go-voy/pkg/aigw"
	"go-voy/pkg/config"
	"go-voy/pkg/policy"
	"go-voy/pkg/stats"
)

func TestRedisMultiReplicaQuotaAndLease(t *testing.T) {
	addr := os.Getenv("AIGW_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("AIGW_TEST_REDIS_ADDR not set; skipping Redis integration test")
	}

	replicas := make([]*policy.PolicyEngine, 3)
	for i := range replicas {
		eng, err := policy.NewEngine(&config.RedisConfig{
			Address:          addr,
			OperationTimeout: config.Duration(500 * time.Millisecond),
		}, stats.NewRegistry())
		if err != nil {
			t.Fatalf("NewEngine[%d]: %v", i, err)
		}
		replicas[i] = eng
		defer eng.Close()
	}

	ctx := context.Background()
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	limit := uint32(3)
	rl := &aigw.RateLimitPolicy{
		Name:        "ratelimit/it-" + suffix,
		Concurrency: &limit,
		FailureMode: aigw.FailClosed,
		Backend:     aigw.BackendRedis,
	}

	var wg sync.WaitGroup
	var admitted atomic.Int32
	leases := make(chan *policy.ConcurrencyLease, 12)
	for i := 0; i < 12; i++ {
		wg.Add(1)
		eng := replicas[i%len(replicas)]
		go func() {
			defer wg.Done()
			res, err := eng.AcquireStage2(ctx, policy.Stage2Request{
				Concurrency: []policy.ConcurrencyBucketRequest{{
					Layer: policy.LayerTeam, Subject: "team-it-" + suffix, TTL: 5 * time.Second,
					Policies: []*aigw.RateLimitPolicy{rl},
				}},
			})
			if err != nil {
				t.Errorf("AcquireStage2: %v", err)
				return
			}
			if res.Allowed {
				admitted.Add(1)
				for _, l := range res.ConcLeases {
					leases <- l
				}
			}
		}()
	}
	wg.Wait()
	close(leases)

	if admitted.Load() != int32(limit) {
		t.Fatalf("expected exactly %d concurrent leases across 3 replicas, got %d", limit, admitted.Load())
	}

	var toRelease []*policy.ConcurrencyLease
	for l := range leases {
		toRelease = append(toRelease, l)
	}
	if err := replicas[0].FinalizeBatch(ctx, toRelease, nil, nil, policy.QuotaReleased, 0, 0); err != nil {
		t.Fatalf("FinalizeBatch release: %v", err)
	}

	// After releasing all leases, a new lease must succeed immediately.
	res, err := replicas[1].AcquireStage2(ctx, policy.Stage2Request{
		Concurrency: []policy.ConcurrencyBucketRequest{{
			Layer: policy.LayerTeam, Subject: "team-it-" + suffix, TTL: 5 * time.Second,
			Policies: []*aigw.RateLimitPolicy{rl},
		}},
	})
	if err != nil || !res.Allowed {
		t.Fatalf("expected lease after full release, res=%+v err=%v", res, err)
	}
	_ = replicas[2].FinalizeBatch(ctx, res.ConcLeases, nil, nil, policy.QuotaReleased, 0, 0)

	// Quota hard-limit atomicity across replicas.
	quotaPol := &aigw.QuotaPolicy{
		Name:           "quota/it-" + suffix,
		Unit:           aigw.UnitTokens,
		Period:         aigw.PeriodDaily,
		Timezone:       "UTC",
		HardLimit:      80,
		MaxReservation: 50,
		FailureMode:    aigw.FailClosed,
	}
	now := time.Now()
	var qAllowed atomic.Int32
	for i := 0; i < 6; i++ {
		wg.Add(1)
		eng := replicas[i%len(replicas)]
		idx := i
		go func() {
			defer wg.Done()
			r, err := eng.AcquireStage2(ctx, policy.Stage2Request{
				Quotas: []policy.QuotaLedgerRequest{{
					Layer: policy.LayerTeam, StableID: "team-q-" + suffix,
					ReservationID: fmt.Sprintf("res-%s-%d", suffix, idx),
					Unit: aigw.UnitTokens, Period: aigw.PeriodDaily, Timezone: "UTC",
					Estimated: 40, Now: now, Policies: []*aigw.QuotaPolicy{quotaPol},
				}},
			})
			if err != nil {
				t.Errorf("AcquireStage2 quota: %v", err)
				return
			}
			if r.Allowed {
				qAllowed.Add(1)
			}
		}()
	}
	wg.Wait()
	if qAllowed.Load() != 2 {
		t.Fatalf("expected exactly 2 quota reservations of 40 against limit 80, got %d", qAllowed.Load())
	}
}
