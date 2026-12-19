package policy

import (
	"context"
	"strconv"
	"time"

	"go-voy/pkg/aigw"
)

type redisCooldownAdapter struct {
	client *respClient
}

// DistributedCooldownStore exposes the policy engine's shared Redis connection
// pool as an aigw.DistributedCooldown backend so 429/5xx provider cooldowns
// propagate immediately across all go-voy replicas. Returns nil when Redis is
// not configured.
func (e *PolicyEngine) DistributedCooldownStore() aigw.DistributedCooldown {
	if e == nil || e.redis == nil || e.redis.client == nil {
		return nil
	}
	return &redisCooldownAdapter{client: e.redis.client}
}

func (a *redisCooldownAdapter) Mark(ctx context.Context, key string, ttl time.Duration) error {
	ms := ttl.Milliseconds()
	if ms < 1 {
		ms = 1
	}
	_, err := a.client.do(ctx, "SET", "aigw:cd:"+key, "1", "PX", strconv.FormatInt(ms, 10))
	return err
}

func (a *redisCooldownAdapter) IsCooling(ctx context.Context, key string) (bool, time.Duration, error) {
	val, err := a.client.do(ctx, "PTTL", "aigw:cd:"+key)
	if err != nil {
		return false, 0, err
	}
	ms := asInt64(val)
	if ms <= 0 {
		return false, 0, nil
	}
	return true, time.Duration(ms) * time.Millisecond, nil
}
