// Package aigwfilter implements the go_voy.filters.http.aigw HTTP stream filter
// that orchestrates VirtualKey authentication, model/route permissions,
// rate-limit/quota reservations, fallback planning, and idempotent finalize.
package aigwfilter

import (
	"context"
	"fmt"
	nethttp "net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"go-voy/pkg/aigw"
	"go-voy/pkg/config"
	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/policy"
	"go-voy/pkg/router"
	"go-voy/pkg/secret"
)

// FilterName is the canonical HTTP filter registration name.
const FilterName = "go_voy.filters.http.aigw"

var (
	idempotencySeq atomic.Uint64
	reservationSeq atomic.Uint64
)

// Dependencies are the shared runtime components injected into the AI filter.
type Dependencies struct {
	RouteHandle *router.ProviderHandle
	Snapshots   *aigw.SnapshotStore
	Secrets     *secret.Store
	Selector    *aigw.PoolSelector
	Cooldown    *aigw.CooldownTracker
	Policy      policy.Engine
	Metrics     *aigw.Metrics
	RequireAuth bool
}

// NewFactory creates the go_voy.filters.http.aigw HTTP filter factory.
func NewFactory(deps Dependencies) voyhttp.FilterFactory {
	if deps.Selector == nil {
		deps.Selector = aigw.NewPoolSelector()
	}
	if deps.Cooldown == nil {
		deps.Cooldown = aigw.NewCooldownTracker()
	}
	return func() voyhttp.StreamFilter {
		return &filter{deps: deps}
	}
}

type filter struct {
	voyhttp.PassThroughFilter

	deps       Dependencies
	route      *router.Route
	snap       *aigw.RuntimeSnapshot
	vk         *aigw.VirtualKey
	identity   *aigw.RequestIdentity
	aiCtx      *aigw.RequestContext
	activeHeld bool

	concLeases []*policy.ConcurrencyLease
	tpmRes     []*policy.TPMReservation
	quotaRes   []*policy.QuotaReservation
	finOnce    sync.Once
}

func (f *filter) DecodeHeaders(ctx *voyhttp.StreamContext, _ voyhttp.HeaderMap, endStream bool) voyhttp.FilterHeadersStatus {
	provider := f.deps.RouteHandle.Get()
	if provider == nil {
		f.sendAIError(ctx, 503, "route configuration warming", "server_error", "warming", nil)
		return voyhttp.StopIterationHeaders
	}
	route := provider.Match(ctx.Request)
	if route == nil {
		f.sendAIError(ctx, 404, "no route match", "invalid_request_error", "no_route", nil)
		return voyhttp.StopIterationHeaders
	}
	if route.AI == nil {
		return voyhttp.ContinueHeaders
	}
	f.route = route

	snap := f.deps.Snapshots.Get()
	if snap == nil {
		f.sendAIError(ctx, 503, "ai gateway snapshot warming", "server_error", "warming", nil)
		return voyhttp.StopIterationHeaders
	}
	f.snap = snap

	if f.deps.RequireAuth || len(snap.VirtualKeys) > 0 {
		vk, id, authErr := aigw.AuthenticateVirtualKey(snap, f.deps.Secrets, ctx.Request.Headers.Get("Authorization"))
		if authErr != nil {
			f.deps.Metrics.RecordAuthFailure(authErr.Reason)
			var extra voyhttp.HeaderMap
			if authErr.StatusCode == 401 {
				extra = voyhttp.HeaderMap{"WWW-Authenticate": []string{`Bearer realm="go-voy"`}}
			}
			f.sendAIError(ctx, authErr.StatusCode, authErr.Message, "authentication_error", authErr.Code, extra)
			return voyhttp.StopIterationHeaders
		}
		if permErr := aigw.CheckRoutePermission(vk, route.Name); permErr != nil {
			f.deps.Metrics.RecordAuthFailure(permErr.Reason)
			f.sendAIError(ctx, permErr.StatusCode, permErr.Message, "permission_error", permErr.Code, nil)
			return voyhttp.StopIterationHeaders
		}
		f.vk = vk
		f.identity = &id
	}

	if endStream {
		f.sendAIError(ctx, 400, "request body is required for AI route", "invalid_request_error", "invalid_request", nil)
		return voyhttp.StopIterationHeaders
	}
	return voyhttp.ContinueHeaders
}

func (f *filter) DecodeData(ctx *voyhttp.StreamContext, _ []byte, endStream bool) voyhttp.FilterDataStatus {
	if !endStream || f.route == nil || f.route.AI == nil {
		return voyhttp.ContinueData
	}

	if f.deps.Metrics != nil && f.deps.Metrics.ActiveRequests != nil {
		f.deps.Metrics.ActiveRequests.Inc()
		f.activeHeld = true
	}

	snap := f.snap
	if snap == nil {
		snap = f.deps.Snapshots.Get()
	}
	if snap == nil {
		f.sendAIError(ctx, 503, "ai gateway snapshot warming", "server_error", "warming", nil)
		return voyhttp.StopIterationData
	}

	meta, err := aigw.ParseChatCompletionsBody(ctx.Request.Headers.Get("Content-Type"), ctx.Request.Body)
	if err != nil {
		f.sendAIError(ctx, 400, err.Error(), "invalid_request_error", "invalid_request", nil)
		return voyhttp.StopIterationData
	}

	if f.vk != nil {
		if permErr := aigw.CheckModelPermission(f.vk, meta.Model); permErr != nil {
			f.deps.Metrics.RecordAuthFailure(permErr.Reason)
			f.sendAIError(ctx, permErr.StatusCode, permErr.Message, "permission_error", permErr.Code, nil)
			return voyhttp.StopIterationData
		}
	}

	aiRoute := f.route.AI
	if meta.Stream && !aiRoute.AllowStreaming {
		f.sendAIError(ctx, 400, "streaming is not supported on this route", "invalid_request_error", "streaming_not_supported", nil)
		return voyhttp.StopIterationData
	}

	primaryPool := aigw.ResolveRoutePool(aiRoute, meta.Model)
	var fb *aigw.FallbackPolicy
	if aiRoute.FallbackPolicy != "" {
		fb = snap.Fallbacks[aiRoute.FallbackPolicy]
	}

	plan, err := aigw.BuildAttemptPlan(snap, f.deps.Selector, f.deps.Cooldown, aiRoute, meta.Model, primaryPool, fb)
	if err != nil {
		f.sendAIError(ctx, 503, err.Error(), "server_error", "no_upstream", nil)
		return voyhttp.StopIterationData
	}

	if meta.Stream && !plan[0].SupportsStreaming {
		f.sendAIError(ctx, 400, "streaming is not supported by the selected provider", "invalid_request_error", "streaming_not_supported", nil)
		return voyhttp.StopIterationData
	}

	resID := fmt.Sprintf("res-%d-%d", time.Now().UnixNano(), reservationSeq.Add(1))
	var estTokens int64
	var softBreached bool

	if f.deps.Policy != nil {
		rlPolicies := f.collectRateLimits(snap, aiRoute)
		qPolicies := f.collectQuotas(snap, aiRoute)
		primaryProvider := plan[0].Provider

		// 1. QPM & Concurrency checks
		for _, pol := range rlPolicies {
			scopeKey := f.scopeKeyFor(pol.Scope, meta.Model, primaryProvider)
			if pol.QPM != nil {
				allowed, retryAfter, err := f.deps.Policy.CheckQPM(ctx.RequestContext(), pol, scopeKey)
				if err != nil {
					f.finalize()
					f.sendAIError(ctx, 503, "policy backend unavailable", "server_error", "policy_backend_unavailable", nil)
					return voyhttp.StopIterationData
				}
				if !allowed {
					f.deps.Metrics.RecordRateLimited(pol.Scope)
					f.finalize()
					f.sendAIError(ctx, 429, "QPM rate limit exceeded", "rate_limit_error", "rate_limit_exceeded", retryAfterHeader(retryAfter))
					return voyhttp.StopIterationData
				}
			}
			if pol.Concurrency != nil {
				lease, allowed, err := f.deps.Policy.AcquireConcurrency(ctx.RequestContext(), pol, scopeKey, 60*time.Second)
				if err != nil {
					f.finalize()
					f.sendAIError(ctx, 503, "policy backend unavailable", "server_error", "policy_backend_unavailable", nil)
					return voyhttp.StopIterationData
				}
				if !allowed {
					f.deps.Metrics.RecordRateLimited(pol.Scope)
					f.finalize()
					f.sendAIError(ctx, 429, "concurrency limit exceeded", "rate_limit_error", "concurrency_exceeded", nil)
					return voyhttp.StopIterationData
				}
				if lease != nil {
					f.concLeases = append(f.concLeases, lease)
				}
			}
		}

		// 2. TPM reservation
		for _, pol := range rlPolicies {
			if pol.TPM == nil {
				continue
			}
			scopeKey := f.scopeKeyFor(pol.Scope, meta.Model, primaryProvider)
			est := aigw.EstimateRequestTokens(ctx.Request.Body, pol.Estimation, 0)
			if est > estTokens {
				estTokens = est
			}
			res, allowed, retryAfter, err := f.deps.Policy.ReserveTPM(ctx.RequestContext(), pol, scopeKey, resID+":"+pol.Name, est)
			if err != nil {
				f.finalize()
				f.sendAIError(ctx, 503, "policy backend unavailable", "server_error", "policy_backend_unavailable", nil)
				return voyhttp.StopIterationData
			}
			if !allowed {
				f.deps.Metrics.RecordRateLimited(pol.Scope)
				f.finalize()
				f.sendAIError(ctx, 429, "TPM rate limit exceeded", "rate_limit_error", "tpm_limit_exceeded", retryAfterHeader(retryAfter))
				return voyhttp.StopIterationData
			}
			if res != nil {
				f.tpmRes = append(f.tpmRes, res)
			}
		}

		// 3. Quota reservation
		now := time.Now()
		for _, pol := range qPolicies {
			if estTokens == 0 {
				estTokens = aigw.EstimateRequestTokens(ctx.Request.Body, aigw.EstimationCharsDiv4, 0)
			}
			estAmount := aigw.EstimateQuotaAmount(pol.Unit, estTokens)
			scopeKey := "global"
			if f.identity != nil && f.identity.TeamID != "" {
				scopeKey = f.identity.TeamID
			}
			qRes, allowed, err := f.deps.Policy.ReserveQuota(ctx.RequestContext(), pol, scopeKey, resID+":"+pol.Name, estAmount, now)
			if err != nil {
				f.finalize()
				f.sendAIError(ctx, 503, "policy backend unavailable", "server_error", "policy_backend_unavailable", nil)
				return voyhttp.StopIterationData
			}
			if !allowed {
				f.deps.Metrics.RecordQuotaRejected()
				f.finalize()
				f.sendAIError(ctx, 429, "quota exceeded", "insufficient_quota", "quota_exceeded", nil)
				return voyhttp.StopIterationData
			}
			if qRes != nil {
				if qRes.SoftBreached {
					softBreached = true
					f.deps.Metrics.RecordQuotaSoftLimit()
				}
				f.quotaRes = append(f.quotaRes, qRes)
			}
		}
	}

	allowRetryPost := fb != nil && fb.AllowRetryNonIdempotent
	idemKey := ""
	if allowRetryPost {
		idemKey = fmt.Sprintf("govoy-%d-%d", time.Now().UnixNano(), idempotencySeq.Add(1))
	}

	rewrite := aigw.RouteRewriteConfig{
		MatchedPrefix:          f.route.MatchedPrefix(),
		PrefixRewrite:          f.route.PrefixRewrite,
		HostRewrite:            f.route.HostRewrite,
		RequestHeadersToAdd:    f.route.RequestHeadersToAdd,
		RequestHeadersToRemove: f.route.RequestHeadersToRemove,
	}

	aiCtx := &aigw.RequestContext{
		Snapshot:          snap,
		Identity:          f.identity,
		VirtualKey:        f.vk,
		RouteName:         f.route.Name,
		RequestedModel:    meta.Model,
		StreamRequested:   meta.Stream,
		PrimaryPool:       primaryPool,
		FallbackPolicy:    fb,
		Plan:              plan,
		AllowRetryPost:    allowRetryPost,
		IdempotencyKey:    idemKey,
		ReservationID:     resID,
		EstimatedTokens:   estTokens,
		SoftLimitBreached: softBreached,
		ConfigGeneration:  snap.Generation,
		Executor: &attemptExecutor{
			req:            ctx.Request,
			requestedModel: meta.Model,
			rewrite:        rewrite,
			snap:           snap,
			secrets:        f.deps.Secrets,
			cooldown:       f.deps.Cooldown,
			metrics:        f.deps.Metrics,
		},
	}
	f.aiCtx = aiCtx
	ctx.Metadata[aigw.RequestContextKey] = aiCtx
	return voyhttp.ContinueData
}

func (f *filter) EncodeHeaders(ctx *voyhttp.StreamContext, _ voyhttp.HeaderMap, _ bool) voyhttp.FilterHeadersStatus {
	if f.aiCtx != nil && ctx.Response != nil {
		hasBillable := false
		for _, a := range f.aiCtx.Attempts {
			if a.Billable {
				hasBillable = true
				break
			}
		}
		f.aiCtx.Usage = aigw.ExtractOpenAIUsage(ctx.Response.StatusCode, ctx.Response.Body, hasBillable)
		f.finalize()
	}
	return voyhttp.ContinueHeaders
}

func (f *filter) OnDestroy() {
	f.finalize()
	if f.activeHeld {
		f.activeHeld = false
		if f.deps.Metrics != nil && f.deps.Metrics.ActiveRequests != nil {
			f.deps.Metrics.ActiveRequests.Dec()
		}
	}
}

// finalize settles or releases all leases and reservations exactly once, using
// a fresh background context so downstream cancellation never aborts cleanup.
func (f *filter) finalize() {
	f.finOnce.Do(func() {
		if f.deps.Policy == nil {
			return
		}
		if len(f.concLeases) == 0 && len(f.tpmRes) == 0 && len(f.quotaRes) == 0 {
			return
		}
		finCtx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()

		for _, lease := range f.concLeases {
			_ = f.deps.Policy.ReleaseConcurrency(finCtx, lease)
		}

		// Determine settlement state:
		//   1. aiCtx == nil or zero attempts (local reject before upstream) -> RELEASED
		//   2. Usage.Source == UPSTREAM or ESTIMATED (2xx upstream response) -> SETTLED
		//   3. Any attempt Billable (timeout/reset/cancel in flight) -> UNKNOWN (do NOT refund quota!)
		//   4. Non-billable upstream rejection (e.g. 429/400/connect-failure before send) -> RELEASED
		state := policy.QuotaReleased
		var actualTokens int64
		if f.aiCtx != nil && len(f.aiCtx.Attempts) > 0 {
			switch f.aiCtx.Usage.Source {
			case aigw.TokenUsageUpstream, aigw.TokenUsageEstimated:
				state = policy.QuotaSettled
				actualTokens = f.aiCtx.Usage.TotalTokens
			default:
				for _, a := range f.aiCtx.Attempts {
					if a.Billable {
						state = policy.QuotaUnknown
						break
					}
				}
			}
			f.aiCtx.FinalizeState = string(state)
		}

		for _, res := range f.tpmRes {
			switch state {
			case policy.QuotaSettled:
				_ = f.deps.Policy.SettleTPM(finCtx, res, actualTokens)
			case policy.QuotaReleased:
				_ = f.deps.Policy.ReleaseTPM(finCtx, res)
			case policy.QuotaUnknown:
				// Keep TPM reserved on uncertain outcome.
			}
		}

		for _, res := range f.quotaRes {
			switch state {
			case policy.QuotaSettled:
				actualAmount := aigw.EstimateQuotaAmount(res.Unit, actualTokens)
				_ = f.deps.Policy.SettleQuota(finCtx, res, actualAmount)
			case policy.QuotaReleased:
				_ = f.deps.Policy.ReleaseQuota(finCtx, res)
			case policy.QuotaUnknown:
				_ = f.deps.Policy.MarkQuotaUnknown(finCtx, res)
			}
		}
	})
}

func (f *filter) collectRateLimits(snap *aigw.RuntimeSnapshot, aiRoute *config.AIRouteConfig) []*aigw.RateLimitPolicy {
	var names []string
	if f.vk != nil && f.vk.RateLimitPolicy != "" {
		names = append(names, f.vk.RateLimitPolicy)
	}
	if aiRoute != nil && aiRoute.RateLimitPolicy != "" {
		names = append(names, aiRoute.RateLimitPolicy)
	}
	seen := make(map[string]struct{}, len(names))
	out := make([]*aigw.RateLimitPolicy, 0, len(names))
	for _, name := range names {
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		if pol, ok := snap.RateLimits[name]; ok {
			out = append(out, pol)
		}
	}
	return out
}

func (f *filter) collectQuotas(snap *aigw.RuntimeSnapshot, aiRoute *config.AIRouteConfig) []*aigw.QuotaPolicy {
	var names []string
	if f.vk != nil && f.vk.QuotaPolicy != "" {
		names = append(names, f.vk.QuotaPolicy)
	}
	if aiRoute != nil && aiRoute.QuotaPolicy != "" {
		names = append(names, aiRoute.QuotaPolicy)
	}
	seen := make(map[string]struct{}, len(names))
	out := make([]*aigw.QuotaPolicy, 0, len(names))
	for _, name := range names {
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		if pol, ok := snap.Quotas[name]; ok {
			out = append(out, pol)
		}
	}
	return out
}

func (f *filter) scopeKeyFor(scope aigw.RateLimitScope, model, provider string) string {
	switch scope {
	case aigw.ScopeKey:
		if f.identity != nil && f.identity.VirtualKeyID != "" {
			return f.identity.VirtualKeyID
		}
	case aigw.ScopeMember:
		if f.identity != nil && f.identity.MemberID != "" {
			return f.identity.MemberID
		}
	case aigw.ScopeTeam:
		if f.identity != nil && f.identity.TeamID != "" {
			return f.identity.TeamID
		}
	case aigw.ScopeModel:
		if model != "" {
			return model
		}
	case aigw.ScopeProvider:
		if provider != "" {
			return provider
		}
	}
	return "default"
}

func retryAfterHeader(d time.Duration) voyhttp.HeaderMap {
	if d <= 0 {
		return nil
	}
	secs := int(d.Seconds())
	if secs < 1 {
		secs = 1
	}
	return voyhttp.HeaderMap{"Retry-After": []string{strconv.Itoa(secs)}}
}

func (f *filter) sendAIError(ctx *voyhttp.StreamContext, status int, msg, errType, code string, extra voyhttp.HeaderMap) {
	body := aigw.OpenAIErrorBody(msg, errType, code)
	ctx.SendLocalReplyWithHeaders(status, "application/json", body, extra)
	if ctx.StreamInfo != nil {
		ctx.StreamInfo.ResponseCode = status
		ctx.StreamInfo.FailureReason = code
	}
}

type attemptExecutor struct {
	req            *voyhttp.Request
	requestedModel string
	rewrite        aigw.RouteRewriteConfig
	snap           *aigw.RuntimeSnapshot
	secrets        *secret.Store
	cooldown       *aigw.CooldownTracker
	metrics        *aigw.Metrics
}

func (e *attemptExecutor) BuildRequest(cand aigw.AttemptCandidate, attempt int, idempotencyKey string, hostAuthority string) (*nethttp.Request, error) {
	return aigw.BuildUpstreamAttemptRequest(e.req, e.secrets, cand, e.requestedModel, e.rewrite, attempt, idempotencyKey, hostAuthority)
}

func (e *attemptExecutor) ShouldCooldown(cand aigw.AttemptCandidate, statusCode int) (bool, time.Duration, aigw.CooldownScope) {
	if e.snap == nil {
		return false, 0, 0
	}
	pool, ok := e.snap.Pools[cand.Pool]
	if !ok || pool.Cooldown == nil {
		return false, 0, 0
	}
	for _, c := range pool.Cooldown.StatusCodes {
		if c == statusCode {
			return true, pool.Cooldown.Duration, pool.Cooldown.Scope
		}
	}
	return false, 0, 0
}

func (e *attemptExecutor) RecordCooldown(cand aigw.AttemptCandidate, upstreamModel string, scope aigw.CooldownScope, d time.Duration) {
	e.cooldown.Mark(scope, cand.Provider, cand.CredentialSecret, upstreamModel, d)
}

func (e *attemptExecutor) RecordAttemptResult(provider string, statusCode int, err error) {
	e.metrics.RecordProviderRequest(provider, statusCode, err)
}

func (e *attemptExecutor) RecordFallback(fromProvider, toProvider, reason string) {
	e.metrics.RecordFallback(fromProvider, toProvider, reason)
}
