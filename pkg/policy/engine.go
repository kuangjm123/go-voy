package policy

import (
	"context"
	"fmt"
	"os"
	"time"

	"go-voy/pkg/aigw"
	"go-voy/pkg/config"
	"go-voy/pkg/stats"
)

const defaultOperationTimeout = 50 * time.Millisecond

// PolicyEngine routes rate-limit and quota checks to Redis or the local
// limiter, applying per-operation timeouts and explicit FailureMode semantics.
type PolicyEngine struct {
	redis          *redisBackend
	local          *localLimiter
	defaultTimeout time.Duration
	redisScope     *stats.Scope
	failOpenScope  *stats.Scope
}

// NewEngine builds a PolicyEngine. When redisCfg is nil, only BACKEND_LOCAL is
// available (or BACKEND_REDIS fails/opens according to policy FailureMode).
func NewEngine(redisCfg *config.RedisConfig, registry *stats.Registry) (*PolicyEngine, error) {
	e := &PolicyEngine{
		local:          newLocalLimiter(),
		defaultTimeout: defaultOperationTimeout,
	}
	if registry != nil {
		e.redisScope = registry.Scope("redis.policy_error_total.")
		e.failOpenScope = registry.Scope("aigw.policy_fail_open_total.")
	}
	if redisCfg != nil {
		if redisCfg.OperationTimeout > 0 {
			e.defaultTimeout = redisCfg.OperationTimeout.Std()
		}
		var username, password string
		if redisCfg.UsernameEnv != "" {
			username = os.Getenv(redisCfg.UsernameEnv)
		}
		if redisCfg.PasswordEnv != "" {
			password = os.Getenv(redisCfg.PasswordEnv)
		}
		rb, err := newRedisBackend(respConfig{
			Address:   redisCfg.Address,
			DB:        redisCfg.DB,
			Username:  username,
			Password:  password,
			TLSCAFile: redisCfg.TLSCAFile,
		})
		if err != nil {
			return nil, err
		}
		e.redis = rb
	}
	return e, nil
}

// Close releases the underlying Redis connection pool.
func (e *PolicyEngine) Close() error {
	if e == nil || e.redis == nil {
		return nil
	}
	return e.redis.Close()
}

func (e *PolicyEngine) opContext(parent context.Context, policyTimeout time.Duration) (context.Context, context.CancelFunc) {
	t := policyTimeout
	if t <= 0 {
		t = e.defaultTimeout
	}
	if t <= 0 {
		t = defaultOperationTimeout
	}
	return context.WithTimeout(parent, t)
}

func (e *PolicyEngine) handleBackendError(op string, mode aigw.FailureMode, err error) (failOpen bool, retErr error) {
	if e.redisScope != nil {
		e.redisScope.Counter(op).Inc()
	}
	if mode == aigw.FailOpen {
		if e.failOpenScope != nil {
			e.failOpenScope.Counter(op).Inc()
		}
		return true, nil
	}
	return false, fmt.Errorf("%w: %s: %v", ErrBackendUnavailable, op, err)
}

func (e *PolicyEngine) CheckQPM(ctx context.Context, pol *aigw.RateLimitPolicy, scopeKey string) (bool, time.Duration, error) {
	if pol == nil || pol.QPM == nil {
		return true, 0, nil
	}
	if pol.Backend == aigw.BackendLocal {
		allowed, retryAfter := e.local.checkQPM(pol.Name, scopeKey, *pol.QPM)
		return allowed, retryAfter, nil
	}
	if e.redis == nil {
		open, err := e.handleBackendError("qpm", pol.FailureMode, ErrBackendUnavailable)
		return open, 0, err
	}
	opCtx, cancel := e.opContext(ctx, pol.OperationTimeout)
	defer cancel()
	allowed, retryAfter, err := e.redis.checkQPM(opCtx, pol.Name, scopeKey, *pol.QPM)
	if err != nil {
		open, fErr := e.handleBackendError("qpm", pol.FailureMode, err)
		return open, 0, fErr
	}
	return allowed, retryAfter, nil
}

func (e *PolicyEngine) AcquireConcurrency(ctx context.Context, pol *aigw.RateLimitPolicy, scopeKey string, ttl time.Duration) (*ConcurrencyLease, bool, error) {
	if pol == nil || pol.Concurrency == nil {
		return nil, true, nil
	}
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	if pol.Backend == aigw.BackendLocal {
		lease, allowed := e.local.acquireConcurrency(pol.Name, scopeKey, *pol.Concurrency, ttl)
		if lease != nil {
			lease.Backend = aigw.BackendLocal
		}
		return lease, allowed, nil
	}
	if e.redis == nil {
		open, err := e.handleBackendError("concurrency_acquire", pol.FailureMode, ErrBackendUnavailable)
		return nil, open, err
	}
	opCtx, cancel := e.opContext(ctx, pol.OperationTimeout)
	defer cancel()
	lease, allowed, err := e.redis.acquireConcurrency(opCtx, pol.Name, scopeKey, *pol.Concurrency, ttl)
	if err != nil {
		open, fErr := e.handleBackendError("concurrency_acquire", pol.FailureMode, err)
		return nil, open, fErr
	}
	return lease, allowed, nil
}

func (e *PolicyEngine) ReleaseConcurrency(ctx context.Context, lease *ConcurrencyLease) error {
	if lease == nil {
		return nil
	}
	if lease.Backend == aigw.BackendLocal {
		e.local.releaseConcurrency(lease)
		return nil
	}
	if e.redis == nil {
		return nil
	}
	opCtx, cancel := e.opContext(ctx, 0)
	defer cancel()
	err := e.redis.releaseConcurrency(opCtx, lease)
	if err != nil && e.redisScope != nil {
		e.redisScope.Counter("concurrency_release").Inc()
	}
	return err
}

func (e *PolicyEngine) ReserveTPM(ctx context.Context, pol *aigw.RateLimitPolicy, scopeKey, reservationID string, estimated int64) (*TPMReservation, bool, time.Duration, error) {
	if pol == nil || pol.TPM == nil {
		return nil, true, 0, nil
	}
	if pol.Backend == aigw.BackendLocal {
		res, allowed, retryAfter := e.local.reserveTPM(pol.Name, scopeKey, reservationID, *pol.TPM, estimated)
		if res != nil {
			res.Backend = aigw.BackendLocal
		}
		return res, allowed, retryAfter, nil
	}
	if e.redis == nil {
		open, err := e.handleBackendError("tpm_reserve", pol.FailureMode, ErrBackendUnavailable)
		return nil, open, 0, err
	}
	opCtx, cancel := e.opContext(ctx, pol.OperationTimeout)
	defer cancel()
	res, allowed, retryAfter, err := e.redis.reserveTPM(opCtx, pol.Name, scopeKey, reservationID, *pol.TPM, estimated)
	if err != nil {
		open, fErr := e.handleBackendError("tpm_reserve", pol.FailureMode, err)
		return nil, open, 0, fErr
	}
	return res, allowed, retryAfter, nil
}

func (e *PolicyEngine) SettleTPM(ctx context.Context, res *TPMReservation, actual int64) error {
	if res == nil {
		return nil
	}
	if res.Backend == aigw.BackendLocal {
		e.local.settleTPM(res, actual)
		return nil
	}
	if e.redis == nil {
		return nil
	}
	opCtx, cancel := e.opContext(ctx, 0)
	defer cancel()
	err := e.redis.settleTPM(opCtx, res, actual)
	if err != nil && e.redisScope != nil {
		e.redisScope.Counter("tpm_settle").Inc()
	}
	return err
}

func (e *PolicyEngine) ReleaseTPM(ctx context.Context, res *TPMReservation) error {
	if res == nil {
		return nil
	}
	if res.Backend == aigw.BackendLocal {
		e.local.releaseTPM(res)
		return nil
	}
	if e.redis == nil {
		return nil
	}
	opCtx, cancel := e.opContext(ctx, 0)
	defer cancel()
	err := e.redis.releaseTPM(opCtx, res)
	if err != nil && e.redisScope != nil {
		e.redisScope.Counter("tpm_release").Inc()
	}
	return err
}

func (e *PolicyEngine) ReserveQuota(ctx context.Context, pol *aigw.QuotaPolicy, scopeKey, reservationID string, estimated int64, now time.Time) (*QuotaReservation, bool, error) {
	if pol == nil {
		return nil, true, nil
	}
	if e.redis == nil {
		open, err := e.handleBackendError("quota_reserve", pol.FailureMode, ErrBackendUnavailable)
		return nil, open, err
	}
	opCtx, cancel := e.opContext(ctx, 0)
	defer cancel()
	res, allowed, err := e.redis.reserveQuota(opCtx, pol, scopeKey, reservationID, estimated, now)
	if err != nil {
		open, fErr := e.handleBackendError("quota_reserve", pol.FailureMode, err)
		return nil, open, fErr
	}
	return res, allowed, nil
}

func (e *PolicyEngine) SettleQuota(ctx context.Context, res *QuotaReservation, actual int64) error {
	if res == nil || e.redis == nil {
		return nil
	}
	opCtx, cancel := e.opContext(ctx, 0)
	defer cancel()
	err := e.redis.settleQuota(opCtx, res, actual)
	if err != nil && e.redisScope != nil {
		e.redisScope.Counter("quota_settle").Inc()
	}
	return err
}

func (e *PolicyEngine) ReleaseQuota(ctx context.Context, res *QuotaReservation) error {
	if res == nil || e.redis == nil {
		return nil
	}
	opCtx, cancel := e.opContext(ctx, 0)
	defer cancel()
	err := e.redis.releaseQuota(opCtx, res)
	if err != nil && e.redisScope != nil {
		e.redisScope.Counter("quota_release").Inc()
	}
	return err
}

func (e *PolicyEngine) MarkQuotaUnknown(ctx context.Context, res *QuotaReservation) error {
	if res == nil || e.redis == nil {
		return nil
	}
	opCtx, cancel := e.opContext(ctx, 0)
	defer cancel()
	err := e.redis.markQuotaUnknown(opCtx, res)
	if err != nil && e.redisScope != nil {
		e.redisScope.Counter("quota_unknown").Inc()
	}
	return err
}
