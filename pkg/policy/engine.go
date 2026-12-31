package policy

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	"go-voy/pkg/aigw"
	"go-voy/pkg/config"
	"go-voy/pkg/stats"
)

const defaultOperationTimeout = 50 * time.Millisecond

// EngineOptions configures optional PolicyEngine behaviors.
type EngineOptions struct {
	ActiveNodes       int
	RetryBaseInterval time.Duration
}

// PolicyEngine routes rate-limit and quota checks to Redis or the local
// limiter, applying per-operation timeouts, scaled local degradation, bounded
// local overdraft, and async compensation retries.
type PolicyEngine struct {
	redis               *redisBackend
	local               *localLimiter
	overdraft           *localOverdraftTracker
	retryQ              *compensationQueue
	defaultTimeout      time.Duration
	redisScope          *stats.Scope
	failOpenScope       *stats.Scope
	receiptMissingScope *stats.Scope
	activeNodes         atomic.Int32
}

// NewEngine builds a PolicyEngine. When redisCfg is nil, only BACKEND_LOCAL is
// available (or BACKEND_REDIS fails/degrades according to policy FailureMode).
func NewEngine(redisCfg *config.RedisConfig, registry *stats.Registry) (*PolicyEngine, error) {
	return NewEngineWithOptions(redisCfg, registry, EngineOptions{})
}

// NewEngineWithOptions builds a PolicyEngine with explicit feature options.
func NewEngineWithOptions(redisCfg *config.RedisConfig, registry *stats.Registry, opts EngineOptions) (*PolicyEngine, error) {
	activeNodes := opts.ActiveNodes
	if activeNodes < 1 {
		activeNodes = 1
	}
	e := &PolicyEngine{
		local:          newLocalLimiter(),
		overdraft:      newLocalOverdraftTracker(),
		defaultTimeout: defaultOperationTimeout,
	}
	e.activeNodes.Store(int32(activeNodes))
	if registry != nil {
		e.redisScope = registry.Scope("redis.policy_error_total.")
		e.failOpenScope = registry.Scope("aigw.policy_fail_open_total.")
		e.receiptMissingScope = registry.Scope("aigw.policy_receipt_missing_total.")
	}
	e.retryQ = newCompensationQueue(opts.RetryBaseInterval, e.redisScope)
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
			e.retryQ.Close()
			return nil, err
		}
		if sec := int64(redisCfg.ReceiptTTL.Std().Seconds()); sec > 0 {
			rb.receiptTTLSec = sec
		}
		if sec := int64(redisCfg.TerminalReceiptTTL.Std().Seconds()); sec > 0 {
			rb.terminalReceiptTTLSec = sec
		}
		rb.receiptMissingScope = e.receiptMissingScope
		e.redis = rb
	}
	return e, nil
}

// ReceiptTTL returns the effective TTL for in-flight RESERVED receipts when
// Redis is configured, or 0 when running without a Redis policy backend.
func (e *PolicyEngine) ReceiptTTL() time.Duration {
	if e == nil || e.redis == nil {
		return 0
	}
	sec := e.redis.receiptTTLSec
	if sec <= 0 {
		sec = defaultReceiptTTLSec
	}
	return time.Duration(sec) * time.Second
}

// SetActiveNodes updates the cluster active node count used for local
// degradation scaling and per-node bounded overdraft budgeting.
func (e *PolicyEngine) SetActiveNodes(n int) {
	if e == nil {
		return
	}
	if n < 1 {
		n = 1
	}
	e.activeNodes.Store(int32(n))
}

// ActiveNodes returns the active node count (>= 1).
func (e *PolicyEngine) ActiveNodes() int {
	if e == nil {
		return 1
	}
	n := int(e.activeNodes.Load())
	if n < 1 {
		return 1
	}
	return n
}

// Close releases the underlying Redis connection pool and stops the retry worker.
func (e *PolicyEngine) Close() error {
	if e == nil {
		return nil
	}
	if e.retryQ != nil {
		e.retryQ.Close()
	}
	if e.redis == nil {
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

// CheckGCRA evaluates a GCRA token bucket (VK or Route QPM).

func (e *PolicyEngine) CheckGCRA(ctx context.Context, req GCRACheckRequest) (*GCRAResult, error) {
	pol := req.Policy
	if pol == nil || pol.QPM == nil {
		return &GCRAResult{Allowed: true}, nil
	}
	qpm := *pol.QPM
	burst := pol.EffectiveBurst()
	key := GCRABucketKey(req.Layer, req.Subject, req.ModelBucket, pol.Name)
	if pol.Backend == aigw.BackendLocal {
		allowed, sh, rem, rst, ra := e.local.checkGCRA(key, qpm, burst, pol.IsShadow())
		return &GCRAResult{
			Allowed:        allowed,
			ShadowBreached: sh,
			Limit:          qpm,
			Burst:          burst,
			Remaining:      rem,
			ResetAfter:     rst,
			RetryAfter:     ra,
			Key:            key,
			QPM:            qpm,
			Layer:          req.Layer,
			PolicyName:     pol.Name,
			Backend:        aigw.BackendLocal,
		}, nil
	}
	if e.redis == nil {
		return e.degradeGCRA(req, key, qpm, burst, ErrBackendUnavailable)
	}
	opCtx, cancel := e.opContext(ctx, pol.OperationTimeout)
	defer cancel()
	res, err := e.redis.checkGCRA(opCtx, req)
	if err != nil {
		return e.degradeGCRA(req, key, qpm, burst, err)
	}
	return res, nil
}

func (e *PolicyEngine) degradeGCRA(req GCRACheckRequest, key string, qpm, burst uint64, cause error) (*GCRAResult, error) {
	pol := req.Policy
	open, fErr := e.handleBackendError("gcra", pol.FailureMode, cause)
	if !open {
		return &GCRAResult{Allowed: false, Limit: qpm, Burst: burst, Layer: req.Layer, PolicyName: pol.Name}, fErr
	}
	// Short-window Redis outage degrades to node-local approximate limiter: ceil(limit / active_nodes).
	nodes := e.ActiveNodes()
	sQPM := scaleByActiveNodes(qpm, nodes)
	sBurst := scaleByActiveNodes(burst, nodes)
	allowed, sh, rem, rst, ra := e.local.checkGCRA(key, sQPM, sBurst, pol.IsShadow())
	return &GCRAResult{
		Allowed:        allowed,
		ShadowBreached: sh,
		Limit:          sQPM,
		Burst:          sBurst,
		Remaining:      rem,
		ResetAfter:     rst,
		RetryAfter:     ra,
		Key:            key,
		QPM:            sQPM,
		Layer:          req.Layer,
		PolicyName:     pol.Name,
		Backend:        aigw.BackendLocal,
	}, nil
}

func (e *PolicyEngine) RollbackGCRA(ctx context.Context, res *GCRAResult) error {
	if res == nil || res.Key == "" || res.QPM == 0 {
		return nil
	}
	// VirtualKey buckets are NEVER rolled back (prevents quota-rejected retry storms).
	if res.Layer == LayerKey {
		return nil
	}
	if res.Backend == aigw.BackendLocal {
		e.local.rollbackGCRA(res.Key, res.QPM)
		return nil
	}
	if e.redis == nil {
		return nil
	}
	opCtx, cancel := e.opContext(ctx, 0)
	defer cancel()
	err := e.redis.rollbackGCRA(opCtx, res)
	if err != nil {
		if e.redisScope != nil {
			e.redisScope.Counter("gcra_rollback").Inc()
		}
		if e.retryQ != nil {
			resCopy := *res
			e.retryQ.Enqueue("gcra_rollback", defaultMaxRetries, func(rCtx context.Context) error {
				return e.redis.rollbackGCRA(rCtx, &resCopy)
			})
		}
	}
	return err
}

func (e *PolicyEngine) RenewConcurrency(ctx context.Context, lease *ConcurrencyLease) error {
	if lease == nil {
		return nil
	}
	if lease.Backend == aigw.BackendLocal {
		e.local.renewConcurrency(lease)
		return nil
	}
	if e.redis == nil {
		return nil
	}
	opCtx, cancel := e.opContext(ctx, 0)
	defer cancel()
	err := e.redis.renewConcurrency(opCtx, lease)
	if err != nil && e.redisScope != nil {
		e.redisScope.Counter("concurrency_renew").Inc()
	}
	return err
}

func (e *PolicyEngine) AcquireStage2(ctx context.Context, req Stage2Request) (*Stage2Result, error) {
	out := &Stage2Result{Allowed: true}
	var (
		redisMetas []*stage2CmdMeta
		redisCmds  []evalCmd
		maxTimeout time.Duration
	)

	// 1. Split local vs Redis buckets; execute local immediately, collect Redis for 1-RTT pipeline.
	for i := range req.Concurrency {
		cr := &req.Concurrency[i]
		var localPols, redisPols []*aigw.RateLimitPolicy
		for _, p := range cr.Policies {
			if p == nil || p.Concurrency == nil {
				continue
			}
			if p.OperationTimeout > maxTimeout {
				maxTimeout = p.OperationTimeout
			}
			if p.Backend == aigw.BackendLocal {
				localPols = append(localPols, p)
			} else {
				redisPols = append(redisPols, p)
			}
		}
		if len(localPols) > 0 {
			key := ConcurrencyBucketKey(cr.Layer, cr.Subject, cr.ModelBucket)
			ttl := cr.TTL
			if ttl <= 0 {
				ttl = 60 * time.Second
			}
			lease, ok, breached, sh := e.local.acquireConcurrencyMulti(key, cr.Layer, ttl, localPols)
			out.ShadowBreaches = append(out.ShadowBreaches, sh...)
			if !ok {
				out.Allowed = false
				out.RejectedKind = "concurrency"
				out.RejectedLayer = cr.Layer
				out.RejectedPolicyName = breached
				_ = e.FinalizeBatch(ctx, out.ConcLeases, out.TPMReservations, out.QuotaReservations, QuotaReleased, 0, 0)
				out.ConcLeases, out.TPMReservations, out.QuotaReservations = nil, nil, nil
				return out, nil
			}
			if lease != nil {
				out.ConcLeases = append(out.ConcLeases, lease)
			}
		}
		if len(redisPols) > 0 {
			if e.redis == nil {
				fm := strictestFailureModeRL(redisPols)
				open, fErr := e.handleBackendError("concurrency_acquire", fm, ErrBackendUnavailable)
				if !open {
					_ = e.FinalizeBatch(ctx, out.ConcLeases, out.TPMReservations, out.QuotaReservations, QuotaReleased, 0, 0)
					return nil, fErr
				}
				continue
			}
			meta := &stage2CmdMeta{kind: "conc", concReq: cr, policiesRL: redisPols}
			cmd, err := e.redis.buildStage2Cmd(meta)
			if err != nil {
				_ = e.FinalizeBatch(ctx, out.ConcLeases, out.TPMReservations, out.QuotaReservations, QuotaReleased, 0, 0)
				return nil, err
			}
			redisMetas = append(redisMetas, meta)
			redisCmds = append(redisCmds, cmd)
		}
	}

	for i := range req.TPM {
		tr := &req.TPM[i]
		var localPols, redisPols []*aigw.RateLimitPolicy
		for _, p := range tr.Policies {
			if p == nil || p.TPM == nil {
				continue
			}
			if p.OperationTimeout > maxTimeout {
				maxTimeout = p.OperationTimeout
			}
			if p.Backend == aigw.BackendLocal {
				localPols = append(localPols, p)
			} else {
				redisPols = append(redisPols, p)
			}
		}
		if len(localPols) > 0 {
			bucket, _ := MinuteBucket(e.local.nowFunc())
			cKey := TPMBucketKey(tr.Layer, tr.Subject, tr.ModelBucket, bucket)
			rKey := TPMReceiptKey(tr.Layer, tr.Subject, tr.ModelBucket, tr.ReservationID)
			res, ok, breached, sh, ra := e.local.reserveTPMMulti(cKey, rKey, tr.Layer, tr.ReservationID, tr.Estimated, localPols)
			out.ShadowBreaches = append(out.ShadowBreaches, sh...)
			if !ok {
				out.Allowed = false
				out.RejectedKind = "tpm"
				out.RejectedLayer = tr.Layer
				out.RejectedPolicyName = breached
				out.RetryAfter = ra
				_ = e.FinalizeBatch(ctx, out.ConcLeases, out.TPMReservations, out.QuotaReservations, QuotaReleased, 0, 0)
				out.ConcLeases, out.TPMReservations, out.QuotaReservations = nil, nil, nil
				return out, nil
			}
			if res != nil {
				out.TPMReservations = append(out.TPMReservations, res)
			}
		}
		if len(redisPols) > 0 {
			if e.redis == nil {
				fm := strictestFailureModeRL(redisPols)
				open, fErr := e.handleBackendError("tpm_reserve", fm, ErrBackendUnavailable)
				if !open {
					_ = e.FinalizeBatch(ctx, out.ConcLeases, out.TPMReservations, out.QuotaReservations, QuotaReleased, 0, 0)
					return nil, fErr
				}
				continue
			}
			meta := &stage2CmdMeta{kind: "tpm", tpmReq: tr, policiesRL: redisPols}
			cmd, err := e.redis.buildStage2Cmd(meta)
			if err != nil {
				_ = e.FinalizeBatch(ctx, out.ConcLeases, out.TPMReservations, out.QuotaReservations, QuotaReleased, 0, 0)
				return nil, err
			}
			redisMetas = append(redisMetas, meta)
			redisCmds = append(redisCmds, cmd)
		}
	}

	for i := range req.Quotas {
		qr := &req.Quotas[i]
		if len(qr.Policies) == 0 {
			continue
		}
		if e.redis == nil {
			fm := strictestFailureModeQ(qr.Policies)
			open, fErr := e.handleBackendError("quota_reserve", fm, ErrBackendUnavailable)
			if !open {
				_ = e.FinalizeBatch(ctx, out.ConcLeases, out.TPMReservations, out.QuotaReservations, QuotaReleased, 0, 0)
				return nil, fErr
			}
			continue
		}
		meta := &stage2CmdMeta{kind: "quota", quotaReq: qr, policiesQ: qr.Policies}
		cmd, err := e.redis.buildStage2Cmd(meta)
		if err != nil {
			_ = e.FinalizeBatch(ctx, out.ConcLeases, out.TPMReservations, out.QuotaReservations, QuotaReleased, 0, 0)
			return nil, err
		}
		redisMetas = append(redisMetas, meta)
		redisCmds = append(redisCmds, cmd)
	}

	if len(redisCmds) == 0 {
		return out, nil
	}

	// 2. Execute all Redis Stage 2 commands in a SINGLE pipelined RTT.
	opCtx, cancel := e.opContext(ctx, maxTimeout)
	defer cancel()
	replies, pipeErr := e.redis.client.EvalPipeline(opCtx, redisCmds)
	if pipeErr != nil {
		// Apply differentiated degradation per policy category on Redis outage:
		//  - Short-window (conc/tpm) FailOpen -> local scaled limiter ceil(limit / active_nodes)
		//  - Quota -> Fail-Closed by default, or bounded local overdraft ceil(total_overdraft_budget / active_nodes)
		if err := e.degradeStage2Metas(ctx, out, redisMetas, pipeErr); err != nil {
			_ = e.FinalizeBatch(ctx, out.ConcLeases, out.TPMReservations, out.QuotaReservations, QuotaReleased, 0, 0)
			return nil, err
		}
		if !out.Allowed {
			_ = e.FinalizeBatch(ctx, out.ConcLeases, out.TPMReservations, out.QuotaReservations, QuotaReleased, 0, 0)
			out.ConcLeases, out.TPMReservations, out.QuotaReservations = nil, nil, nil
		}
		return out, nil
	}

	// 3. Parse every reply; collect all acquired resources so compensation can roll back cleanly.
	var hardErr error
	for i, rep := range replies {
		meta := redisMetas[i]
		if rep.err != nil {
			var fm aigw.FailureMode
			if meta.kind == "quota" {
				fm = strictestFailureModeQ(meta.policiesQ)
			} else {
				fm = strictestFailureModeRL(meta.policiesRL)
			}
			open, fErr := e.handleBackendError("stage2_"+meta.kind, fm, rep.err)
			if !open && hardErr == nil {
				hardErr = fErr
			}
			continue
		}
		arr, ok := rep.val.([]any)
		if !ok {
			if hardErr == nil {
				hardErr = fmt.Errorf("unexpected stage2 %s reply %T", meta.kind, rep.val)
			}
			continue
		}
		switch meta.kind {
		case "conc":
			if len(arr) < 4 {
				continue
			}
			allowed := asInt64(arr[0]) == 1
			breachedIdx := int(asInt64(arr[2]))
			shadowMask := asInt64(arr[3])
			out.ShadowBreaches = append(out.ShadowBreaches, extractShadowNamesRL(meta.policiesRL, shadowMask)...)
			if allowed {
				out.ConcLeases = append(out.ConcLeases, &ConcurrencyLease{
					Key:        meta.key,
					Layer:      meta.concReq.Layer,
					Token:      meta.token,
					Backend:    aigw.BackendRedis,
					TTL:        meta.ttl,
					AcquiredAt: meta.now,
					ExpiresAt:  meta.now.Add(meta.ttl),
				})
			} else if out.Allowed {
				out.Allowed = false
				out.RejectedKind = "concurrency"
				out.RejectedLayer = meta.concReq.Layer
				if breachedIdx >= 1 && breachedIdx <= len(meta.policiesRL) {
					out.RejectedPolicyName = meta.policiesRL[breachedIdx-1].Name
				}
			}

		case "tpm":
			if len(arr) < 4 {
				continue
			}
			allowed := asInt64(arr[0]) == 1
			breachedIdx := int(asInt64(arr[2]))
			shadowMask := asInt64(arr[3])
			out.ShadowBreaches = append(out.ShadowBreaches, extractShadowNamesRL(meta.policiesRL, shadowMask)...)
			if allowed {
				out.TPMReservations = append(out.TPMReservations, &TPMReservation{
					ReservationID: meta.tpmReq.ReservationID,
					CounterKey:    meta.key,
					ReceiptKey:    meta.receiptKey,
					Layer:         meta.tpmReq.Layer,
					Estimated:     meta.tpmReq.Estimated,
					Backend:       aigw.BackendRedis,
				})
			} else if out.Allowed {
				out.Allowed = false
				out.RejectedKind = "tpm"
				out.RejectedLayer = meta.tpmReq.Layer
				out.RetryAfter = meta.retryAfter
				if breachedIdx >= 1 && breachedIdx <= len(meta.policiesRL) {
					out.RejectedPolicyName = meta.policiesRL[breachedIdx-1].Name
				}
			}

		case "quota":
			if len(arr) < 6 {
				continue
			}
			allowed := asInt64(arr[0]) == 1
			reservedAmt := asInt64(arr[1])
			softBreached := asInt64(arr[2]) == 1
			breachedIdx := int(asInt64(arr[3]))
			shadowMask := asInt64(arr[4])
			out.ShadowBreaches = append(out.ShadowBreaches, extractShadowNamesQ(meta.policiesQ, shadowMask)...)
			if softBreached {
				out.SoftBreached = true
			}
			if allowed {
				polName := ""
				if len(meta.policiesQ) > 0 {
					polName = meta.policiesQ[0].Name
				}
				out.QuotaReservations = append(out.QuotaReservations, &QuotaReservation{
					ReservationID: meta.quotaReq.ReservationID,
					LedgerKey:     meta.key,
					ReceiptKey:    meta.receiptKey,
					Layer:         meta.quotaReq.Layer,
					StableID:      meta.quotaReq.StableID,
					PolicyName:    polName,
					Period:        meta.quotaReq.Period,
					Timezone:      meta.quotaReq.Timezone,
					PeriodKey:     meta.periodKey,
					Unit:          meta.quotaReq.Unit,
					Currency:      meta.quotaReq.Currency,
					Estimated:     reservedAmt,
					SoftBreached:  softBreached,
				})
			} else if out.Allowed {
				out.Allowed = false
				out.RejectedKind = "quota"
				out.RejectedLayer = meta.quotaReq.Layer
				if breachedIdx >= 1 && breachedIdx <= len(meta.policiesQ) {
					out.RejectedPolicyName = meta.policiesQ[breachedIdx-1].Name
				}
			}
		}
	}

	// 4. Unified compensation: if any ENFORCE policy rejected or a FailClosed error
	// occurred, release every Stage 2 reservation acquired in this batch.
	if hardErr != nil || !out.Allowed {
		compCtx, compCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		_ = e.FinalizeBatch(compCtx, out.ConcLeases, out.TPMReservations, out.QuotaReservations, QuotaReleased, 0, 0)
		compCancel()
		out.ConcLeases = nil
		out.TPMReservations = nil
		out.QuotaReservations = nil
		if hardErr != nil {
			return nil, hardErr
		}
	}
	return out, nil
}

func (e *PolicyEngine) degradeStage2Metas(_ context.Context, out *Stage2Result, metas []*stage2CmdMeta, cause error) error {
	nodes := e.ActiveNodes()
	for _, meta := range metas {
		switch meta.kind {
		case "conc":
			fm := strictestFailureModeRL(meta.policiesRL)
			open, fErr := e.handleBackendError("stage2_conc", fm, cause)
			if !open {
				return fErr
			}
			scaled := scaledRateLimitPolicies(meta.policiesRL, nodes)
			ttl := meta.concReq.TTL
			if ttl <= 0 {
				ttl = 60 * time.Second
			}
			lease, ok, breached, sh := e.local.acquireConcurrencyMulti(meta.key, meta.concReq.Layer, ttl, scaled)
			out.ShadowBreaches = append(out.ShadowBreaches, sh...)
			if !ok {
				if out.Allowed {
					out.Allowed = false
					out.RejectedKind = "concurrency"
					out.RejectedLayer = meta.concReq.Layer
					out.RejectedPolicyName = breached
				}
				continue
			}
			if lease != nil {
				out.ConcLeases = append(out.ConcLeases, lease)
			}

		case "tpm":
			fm := strictestFailureModeRL(meta.policiesRL)
			open, fErr := e.handleBackendError("stage2_tpm", fm, cause)
			if !open {
				return fErr
			}
			scaled := scaledRateLimitPolicies(meta.policiesRL, nodes)
			res, ok, breached, sh, ra := e.local.reserveTPMMulti(meta.key, meta.receiptKey, meta.tpmReq.Layer, meta.tpmReq.ReservationID, meta.tpmReq.Estimated, scaled)
			out.ShadowBreaches = append(out.ShadowBreaches, sh...)
			if !ok {
				if out.Allowed {
					out.Allowed = false
					out.RejectedKind = "tpm"
					out.RejectedLayer = meta.tpmReq.Layer
					out.RejectedPolicyName = breached
					out.RetryAfter = ra
				}
				continue
			}
			if res != nil {
				out.TPMReservations = append(out.TPMReservations, res)
			}

		case "quota":
			if e.redisScope != nil {
				e.redisScope.Counter("stage2_quota").Inc()
			}
			perNodeBudget, canOverdraft := minOverdraftBudgetPerNode(meta.policiesQ, nodes)
			if canOverdraft {
				if e.overdraft.Reserve(meta.key, meta.quotaReq.Estimated, perNodeBudget) {
					if e.failOpenScope != nil {
						e.failOpenScope.Counter("quota_bounded_overdraft").Inc()
					}
					polName := ""
					if len(meta.policiesQ) > 0 {
						polName = meta.policiesQ[0].Name
					}
					out.QuotaReservations = append(out.QuotaReservations, &QuotaReservation{
						ReservationID:  meta.quotaReq.ReservationID,
						LedgerKey:      meta.key,
						ReceiptKey:     meta.receiptKey,
						Layer:          meta.quotaReq.Layer,
						StableID:       meta.quotaReq.StableID,
						PolicyName:     polName,
						Period:         meta.quotaReq.Period,
						Timezone:       meta.quotaReq.Timezone,
						PeriodKey:      meta.periodKey,
						Unit:           meta.quotaReq.Unit,
						Currency:       meta.quotaReq.Currency,
						Estimated:      meta.quotaReq.Estimated,
						LocalOverdraft: true,
					})
					continue
				}
				// Bounded overdraft exhausted -> reject as insufficient_quota!
				if out.Allowed {
					out.Allowed = false
					out.RejectedKind = "quota"
					out.RejectedLayer = meta.quotaReq.Layer
					if len(meta.policiesQ) > 0 {
						out.RejectedPolicyName = meta.policiesQ[0].Name
					}
				}
				continue
			}
			fm := strictestFailureModeQ(meta.policiesQ)
			if fm == aigw.FailOpen {
				if e.failOpenScope != nil {
					e.failOpenScope.Counter("stage2_quota").Inc()
				}
				continue
			}
			return fmt.Errorf("%w: stage2_quota: %v", ErrBackendUnavailable, cause)
		}
	}
	return nil
}

func (e *PolicyEngine) FinalizeBatch(
	ctx context.Context,
	leases []*ConcurrencyLease,
	tpmRes []*TPMReservation,
	quotaRes []*QuotaReservation,
	state QuotaState,
	actualTokens int64,
	actualMicros int64,
) error {
	for _, l := range leases {
		if l != nil && l.Backend == aigw.BackendLocal {
			e.local.releaseConcurrencyKey(l)
		}
	}
	for _, tr := range tpmRes {
		if tr != nil && tr.Backend == aigw.BackendLocal {
			switch state {
			case QuotaSettled:
				e.local.settleTPMKey(tr, actualTokens)
			case QuotaReleased:
				e.local.releaseTPMKey(tr)
			}
		}
	}
	// Handle bounded local overdraft settlement/release and enqueue async Redis recovery backfill.
	for _, qr := range quotaRes {
		if qr == nil || !qr.LocalOverdraft {
			continue
		}
		switch state {
		case QuotaReleased:
			e.overdraft.Release(qr.LedgerKey, qr.Estimated)
		case QuotaSettled:
			amt := actualTokens
			if qr.Unit == aigw.UnitMicros {
				amt = actualMicros
			}
			e.overdraft.Settle(qr.LedgerKey, qr.Estimated, amt)
			if amt > 0 && e.redis != nil && e.retryQ != nil {
				lKey := qr.LedgerKey
				e.retryQ.Enqueue("overdraft_backfill", defaultMaxRetries, func(rCtx context.Context) error {
					if err := e.redis.backfillQuota(rCtx, lKey, amt, 7*86400); err != nil {
						return err
					}
					e.overdraft.MarkBackfilled(lKey, amt)
					return nil
				})
			}
		case QuotaUnknown:
			// Keep estimated amount charged against local overdraft & backfill conservatively.
			if qr.Estimated > 0 && e.redis != nil && e.retryQ != nil {
				lKey, est := qr.LedgerKey, qr.Estimated
				e.retryQ.Enqueue("overdraft_backfill", defaultMaxRetries, func(rCtx context.Context) error {
					if err := e.redis.backfillQuota(rCtx, lKey, est, 7*86400); err != nil {
						return err
					}
					e.overdraft.MarkBackfilled(lKey, est)
					return nil
				})
			}
		}
	}
	if e.redis == nil {
		return nil
	}
	opCtx, cancel := e.opContext(ctx, 0)
	defer cancel()
	err := e.redis.finalizeBatchPipeline(opCtx, leases, tpmRes, quotaRes, state, actualTokens, actualMicros)
	if err != nil {
		if e.redisScope != nil {
			e.redisScope.Counter("finalize_batch").Inc()
		}
		// Enqueue idempotent async retry so transient Redis timeouts do not leak leases or quotas.
		if e.retryQ != nil {
			leasesCp := append([]*ConcurrencyLease(nil), leases...)
			tpmCp := append([]*TPMReservation(nil), tpmRes...)
			qCp := append([]*QuotaReservation(nil), quotaRes...)
			e.retryQ.Enqueue("finalize_batch", defaultMaxRetries, func(rCtx context.Context) error {
				return e.redis.finalizeBatchPipeline(rCtx, leasesCp, tpmCp, qCp, state, actualTokens, actualMicros)
			})
		}
	}
	return err
}

func strictestFailureModeRL(pols []*aigw.RateLimitPolicy) aigw.FailureMode {
	for _, p := range pols {
		if p != nil && !p.IsShadow() && p.FailureMode == aigw.FailClosed {
			return aigw.FailClosed
		}
	}
	return aigw.FailOpen
}

func strictestFailureModeQ(pols []*aigw.QuotaPolicy) aigw.FailureMode {
	for _, p := range pols {
		if p != nil && !p.IsShadow() && p.FailureMode == aigw.FailClosed {
			return aigw.FailClosed
		}
	}
	return aigw.FailOpen
}

func extractShadowNamesRL(pols []*aigw.RateLimitPolicy, mask int64) []string {
	if mask == 0 {
		return nil
	}
	var out []string
	for i, p := range pols {
		if (mask&(1<<uint(i))) != 0 && p != nil {
			out = append(out, p.Name)
		}
	}
	return out
}

func extractShadowNamesQ(pols []*aigw.QuotaPolicy, mask int64) []string {
	if mask == 0 {
		return nil
	}
	var out []string
	for i, p := range pols {
		if (mask&(1<<uint(i))) != 0 && p != nil {
			out = append(out, p.Name)
		}
	}
	return out
}
