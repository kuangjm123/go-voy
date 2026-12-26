package policy

import (
	"context"
	"fmt"
	"strconv"
	"time"

	rgruntime "go-voy/pkg/routegroup/runtime"
)

type redisRoutingKV struct {
	rb *redisBackend
}

// SharedRoutingKV exposes the policy engine's shared Redis connection pool as a
// routegroup/runtime.SharedKV so rests, two-level concurrency lanes, session
// affinity, and turn rules are shared across multi-replica go-voy instances.
// Returns nil when Redis is not configured (smoothly degrading to local memory).
func (e *PolicyEngine) SharedRoutingKV() rgruntime.SharedKV {
	if e == nil || e.redis == nil || e.redis.client == nil {
		return nil
	}
	return &redisRoutingKV{rb: e.redis}
}

func (k *redisRoutingKV) Get(ctx context.Context, key string) (string, bool, error) {
	val, err := k.rb.client.do(ctx, "GET", key)
	if err != nil {
		return "", false, err
	}
	if val == nil {
		return "", false, nil
	}
	if s, ok := val.(string); ok {
		return s, true, nil
	}
	return fmt.Sprint(val), true, nil
}

func (k *redisRoutingKV) Set(ctx context.Context, key, val string, ttl time.Duration) error {
	if ttl > 0 {
		ms := ttl.Milliseconds()
		if ms < 1 {
			ms = 1
		}
		_, err := k.rb.client.do(ctx, "SET", key, val, "PX", strconv.FormatInt(ms, 10))
		return err
	}
	_, err := k.rb.client.do(ctx, "SET", key, val)
	return err
}

func (k *redisRoutingKV) Delete(ctx context.Context, key string) error {
	_, err := k.rb.client.do(ctx, "DEL", key)
	return err
}

func (k *redisRoutingKV) AcquireLane(ctx context.Context, laneKey string, limit int, ttl time.Duration) (string, bool, error) {
	if limit <= 0 {
		return "unlimited", true, nil
	}
	now := k.rb.now()
	nowMs := now.UnixMilli()
	expMs := now.Add(ttl).UnixMilli()
	keyTTLms := (ttl * 2).Milliseconds()
	if keyTTLms < 1000 {
		keyTTLms = 1000
	}
	token := fmt.Sprintf("rglane-%s-%d-%d", k.rb.instanceID, now.UnixNano(), k.rb.seq.Add(1))
	val, err := k.rb.client.Eval(ctx, luaAcquireConcurrency, []string{laneKey},
		strconv.FormatInt(nowMs, 10),
		strconv.FormatInt(expMs, 10),
		strconv.Itoa(limit),
		token,
		strconv.FormatInt(keyTTLms, 10),
	)
	if err != nil {
		return "", false, err
	}
	if asInt64(val) != 1 {
		return "", false, nil
	}
	return token, true, nil
}

func (k *redisRoutingKV) ReleaseLane(ctx context.Context, laneKey, token string) error {
	if token == "" || token == "unlimited" {
		return nil
	}
	_, err := k.rb.client.Eval(ctx, luaReleaseConcurrency, []string{laneKey}, token)
	return err
}
