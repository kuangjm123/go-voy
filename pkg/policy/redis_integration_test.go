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
		Scope:       aigw.ScopeTeam,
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
			lease, allowed, err := eng.AcquireConcurrency(ctx, rl, "team-it", 5*time.Second)
			if err != nil {
				t.Errorf("AcquireConcurrency: %v", err)
				return
			}
			if allowed {
				admitted.Add(1)
				leases <- lease
			}
		}()
	}
	wg.Wait()
	close(leases)

	if admitted.Load() != int32(limit) {
		t.Fatalf("expected exactly %d concurrent leases across 3 replicas, got %d", limit, admitted.Load())
	}

	for l := range leases {
		if err := replicas[0].ReleaseConcurrency(ctx, l); err != nil {
			t.Fatalf("ReleaseConcurrency: %v", err)
		}
	}

	// After releasing all leases, a new lease must succeed immediately.
	lease, allowed, err := replicas[1].AcquireConcurrency(ctx, rl, "team-it", 5*time.Second)
	if err != nil || !allowed {
		t.Fatalf("expected lease after full release, allowed=%v err=%v", allowed, err)
	}
	_ = replicas[2].ReleaseConcurrency(ctx, lease)

	// Quota hard-limit atomicity across replicas.
	quotaPol := &aigw.QuotaPolicy{
		Name:           "quota/it-" + suffix,
		Unit:           aigw.UnitTokens,
		Period:         aigw.PeriodDaily,
		Timezone:       "UTC",
		HardLimit:      100,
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
			_, ok, err := eng.ReserveQuota(ctx, quotaPol, "team-q", fmt.Sprintf("res-%s-%d", suffix, idx), 40, now)
			if err != nil {
				t.Errorf("ReserveQuota: %v", err)
				return
			}
			if ok {
				qAllowed.Add(1)
			}
		}()
	}
	wg.Wait()
	if qAllowed.Load() != 2 {
		t.Fatalf("expected exactly 2 quota reservations of 40 against limit 100, got %d", qAllowed.Load())
	}
}
