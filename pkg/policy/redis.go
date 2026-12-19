package policy

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strconv"
	"sync/atomic"
	"time"

	"go-voy/pkg/aigw"
)

type redisBackend struct {
	client     *respClient
	instanceID string
	seq        atomic.Uint64
	now        func() time.Time
}

func newRedisBackend(cfg respConfig) (*redisBackend, error) {
	cli, err := newRESPClient(cfg)
	if err != nil {
		return nil, err
	}
	var rb [8]byte
	_, _ = rand.Read(rb[:])
	return &redisBackend{
		client:     cli,
		instanceID: hex.EncodeToString(rb[:]),
		now:        time.Now,
	}, nil
}

func (r *redisBackend) Close() error {
	if r == nil || r.client == nil {
		return nil
	}
	return r.client.Close()
}

func (r *redisBackend) checkQPM(ctx context.Context, policyName, scopeKey string, limit uint64) (bool, time.Duration, error) {
	bucket, retryAfter := MinuteBucket(r.now())
	key := fmt.Sprintf("aigw:qpm:%s:%s:%d", policyName, scopeKey, bucket)
	val, err := r.client.Eval(ctx, luaCheckQPM, []string{key}, strconv.FormatUint(limit, 10), "120")
	if err != nil {
		return false, 0, err
	}
	ok := asInt64(val) == 1
	if !ok {
		return false, retryAfter, nil
	}
	return true, 0, nil
}

func (r *redisBackend) acquireConcurrency(ctx context.Context, policyName, scopeKey string, limit uint32, ttl time.Duration) (*ConcurrencyLease, bool, error) {
	now := r.now()
	nowMs := now.UnixMilli()
	exp := now.Add(ttl)
	expMs := exp.UnixMilli()
	keyTTLms := (ttl * 2).Milliseconds()
	if keyTTLms < 1000 {
		keyTTLms = 1000
	}
	token := fmt.Sprintf("lease-%s-%d-%d", r.instanceID, now.UnixNano(), r.seq.Add(1))
	key := fmt.Sprintf("aigw:conc:%s:%s", policyName, scopeKey)

	val, err := r.client.Eval(ctx, luaAcquireConcurrency, []string{key},
		strconv.FormatInt(nowMs, 10),
		strconv.FormatInt(expMs, 10),
		strconv.FormatUint(uint64(limit), 10),
		token,
		strconv.FormatInt(keyTTLms, 10),
	)
	if err != nil {
		return nil, false, err
	}
	if asInt64(val) != 1 {
		return nil, false, nil
	}
	return &ConcurrencyLease{
		PolicyName: policyName,
		ScopeKey:   scopeKey,
		Token:      token,
		Backend:    aigw.BackendRedis,
		ExpiresAt:  exp,
	}, true, nil
}

func (r *redisBackend) releaseConcurrency(ctx context.Context, lease *ConcurrencyLease) error {
	if lease == nil {
		return nil
	}
	key := fmt.Sprintf("aigw:conc:%s:%s", lease.PolicyName, lease.ScopeKey)
	_, err := r.client.Eval(ctx, luaReleaseConcurrency, []string{key}, lease.Token)
	return err
}

func (r *redisBackend) reserveTPM(ctx context.Context, policyName, scopeKey, reservationID string, limit uint64, estimated int64) (*TPMReservation, bool, time.Duration, error) {
	bucket, retryAfter := MinuteBucket(r.now())
	tag := fmt.Sprintf("{%s:%s}", policyName, scopeKey)
	cKey := fmt.Sprintf("aigw:tpm:%s:%d", tag, bucket)
	rKey := fmt.Sprintf("aigw:tpm:res:%s:%s", tag, reservationID)

	val, err := r.client.Eval(ctx, luaReserveTPM, []string{cKey, rKey},
		strconv.FormatUint(limit, 10),
		strconv.FormatInt(estimated, 10),
		"180",
		"3600",
	)
	if err != nil {
		return nil, false, 0, err
	}
	if asInt64(val) != 1 {
		return nil, false, retryAfter, nil
	}
	return &TPMReservation{
		ReservationID: reservationID,
		PolicyName:    policyName,
		ScopeKey:      scopeKey,
		WindowKey:     cKey,
		Estimated:     estimated,
		Backend:       aigw.BackendRedis,
	}, true, 0, nil
}

func (r *redisBackend) settleTPM(ctx context.Context, res *TPMReservation, actual int64) error {
	if res == nil {
		return nil
	}
	tag := fmt.Sprintf("{%s:%s}", res.PolicyName, res.ScopeKey)
	rKey := fmt.Sprintf("aigw:tpm:res:%s:%s", tag, res.ReservationID)
	_, err := r.client.Eval(ctx, luaSettleTPM, []string{res.WindowKey, rKey}, strconv.FormatInt(actual, 10))
	return err
}

func (r *redisBackend) releaseTPM(ctx context.Context, res *TPMReservation) error {
	if res == nil {
		return nil
	}
	tag := fmt.Sprintf("{%s:%s}", res.PolicyName, res.ScopeKey)
	rKey := fmt.Sprintf("aigw:tpm:res:%s:%s", tag, res.ReservationID)
	_, err := r.client.Eval(ctx, luaReleaseTPM, []string{res.WindowKey, rKey})
	return err
}

func (r *redisBackend) reserveQuota(ctx context.Context, pol *aigw.QuotaPolicy, scopeKey, reservationID string, estimated int64, now time.Time) (*QuotaReservation, bool, error) {
	periodKey, ttl, err := QuotaPeriodWindow(pol.Period, pol.Timezone, now)
	if err != nil {
		return nil, false, err
	}
	tag := fmt.Sprintf("{%s:%s}", pol.Name, scopeKey)
	cKey := fmt.Sprintf("aigw:quota:%s:%s", tag, periodKey)
	rKey := fmt.Sprintf("aigw:quota:res:%s:%s", tag, reservationID)

	var soft uint64
	if pol.SoftLimit != nil {
		soft = *pol.SoftLimit
	}
	ttlSec := int64(ttl.Seconds())
	if ttlSec < 3600 {
		ttlSec = 3600
	}

	val, err := r.client.Eval(ctx, luaReserveQuota, []string{cKey, rKey},
		strconv.FormatUint(pol.HardLimit, 10),
		strconv.FormatUint(soft, 10),
		strconv.FormatUint(pol.MaxReservation, 10),
		strconv.FormatInt(estimated, 10),
		strconv.FormatInt(ttlSec, 10),
		"604800",
	)
	if err != nil {
		return nil, false, err
	}
	arr, ok := val.([]any)
	if !ok || len(arr) < 2 {
		return nil, false, fmt.Errorf("unexpected luaReserveQuota reply %T", val)
	}
	allowed := asInt64(arr[0]) == 1
	softBreached := asInt64(arr[1]) == 1
	if !allowed {
		return nil, false, nil
	}
	return &QuotaReservation{
		ReservationID: reservationID,
		PolicyName:    pol.Name,
		ScopeKey:      scopeKey,
		PeriodKey:     periodKey,
		Unit:          pol.Unit,
		Currency:      pol.Currency,
		Estimated:     estimated,
		SoftBreached:  softBreached,
	}, true, nil
}

func (r *redisBackend) settleQuota(ctx context.Context, res *QuotaReservation, actual int64) error {
	if res == nil {
		return nil
	}
	tag := fmt.Sprintf("{%s:%s}", res.PolicyName, res.ScopeKey)
	cKey := fmt.Sprintf("aigw:quota:%s:%s", tag, res.PeriodKey)
	rKey := fmt.Sprintf("aigw:quota:res:%s:%s", tag, res.ReservationID)
	_, err := r.client.Eval(ctx, luaSettleQuota, []string{cKey, rKey}, strconv.FormatInt(actual, 10))
	return err
}

func (r *redisBackend) releaseQuota(ctx context.Context, res *QuotaReservation) error {
	if res == nil {
		return nil
	}
	tag := fmt.Sprintf("{%s:%s}", res.PolicyName, res.ScopeKey)
	cKey := fmt.Sprintf("aigw:quota:%s:%s", tag, res.PeriodKey)
	rKey := fmt.Sprintf("aigw:quota:res:%s:%s", tag, res.ReservationID)
	_, err := r.client.Eval(ctx, luaReleaseQuota, []string{cKey, rKey})
	return err
}

func (r *redisBackend) markQuotaUnknown(ctx context.Context, res *QuotaReservation) error {
	if res == nil {
		return nil
	}
	tag := fmt.Sprintf("{%s:%s}", res.PolicyName, res.ScopeKey)
	cKey := fmt.Sprintf("aigw:quota:%s:%s", tag, res.PeriodKey)
	rKey := fmt.Sprintf("aigw:quota:res:%s:%s", tag, res.ReservationID)
	_, err := r.client.Eval(ctx, luaMarkQuotaUnknown, []string{cKey, rKey})
	return err
}

func asInt64(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	default:
		return 0
	}
}
