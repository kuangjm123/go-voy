// Package aigwfilter implements the go_voy.filters.http.aigw HTTP stream filter
// that orchestrates VirtualKey authentication, model/route permissions,
// rate-limit/quota reservations, fallback planning, and idempotent finalize.
package aigwfilter

import (
	"context"
	"encoding/json"
	"fmt"
	nethttp "net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/aigw"
	"go-voy/pkg/aigw/codec"
	"go-voy/pkg/bundle"
	"go-voy/pkg/config"
	"go-voy/pkg/guardrails"
	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/policy"
	"go-voy/pkg/report"
	rgruntime "go-voy/pkg/routegroup/runtime"
	"go-voy/pkg/router"
)

// FilterName is the canonical HTTP filter registration name.
const FilterName = "go_voy.filters.http.aigw"

var (
	idempotencySeq atomic.Uint64
	reservationSeq atomic.Uint64
)

// Dependencies are the shared runtime components injected into the AI filter.
type Dependencies struct {
	NodeID          string
	RouteConfigName string
	StaticRoute     *router.Provider // non-nil only for static inline RouteConfig listeners
	Bundles         *bundle.Store
	Selector        *aigw.PoolSelector
	Cooldown        *aigw.CooldownTracker
	Policy          policy.Engine
	UsageReporter   report.UsageReporter
	BillingReporter report.BillingReporter
	Metrics         *aigw.Metrics
	Security        *aigw.SecurityPolicy
	Guardrails      *guardrails.Chain
	Cache           *aigw.ResponseCache
	Adaptive        *aigw.AdaptiveTracker
	RouteEngine     *rgruntime.Engine
	RequireAuth     bool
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
	vk         *aigw.VirtualKey
	identity   *aigw.RequestIdentity
	aiCtx      *aigw.RequestContext
	activeHeld bool

	requestUUID   string
	requestID     string
	apiPath       string
	startedAt     time.Time
	ttfb          time.Duration
	responseCode  int
	failureReason string
	reqModel      string
	userPrompt    string
	configGen     uint64
	isAIRoute     bool

	concLeases       []*policy.ConcurrencyLease
	tpmRes           []*policy.TPMReservation
	quotaRes         []*policy.QuotaReservation
	reserveEmitted   bool
	reservedMicros   int64
	reservedCurr     string
	reservationID    string
	finOnce          sync.Once
	streaming        bool
	streamed         bool
	streamActiveHeld bool
	downstreamProto  codec.Protocol
	sseParser        *aigw.SSEParser
	streamAdapter    *codec.StreamAdapter
	guardState       *guardrails.RequestState
	cacheReqBody     []byte
	streamBlocked    bool
	modelRoute       parsedModelRoute
}

func (f *filter) currentBundle(ctx *voyhttp.StreamContext) *bundle.RuntimeBundle {
	if ctx != nil {
		if b, ok := ctx.ConfigSnapshot.(*bundle.RuntimeBundle); ok && b != nil {
			return b
		}
	}
	if f.deps.Bundles != nil {
		b := f.deps.Bundles.Load()
		if b != nil && ctx != nil {
			ctx.ConfigSnapshot = b
		}
		return b
	}
	return nil
}

func (f *filter) resolveProvider(b *bundle.RuntimeBundle) *router.Provider {
	if f.deps.RouteConfigName != "" {
		return b.RouteProvider(f.deps.RouteConfigName)
	}
	return f.deps.StaticRoute
}

func (f *filter) DecodeHeaders(ctx *voyhttp.StreamContext, _ voyhttp.HeaderMap, endStream bool) voyhttp.FilterHeadersStatus {
	f.startedAt = time.Now()
	f.requestUUID = aigw.NewUUIDv4()
	if ctx.Request != nil {
		f.apiPath = ctx.Request.Path
		f.downstreamProto = codec.DetectDownstreamProtocol(f.apiPath, func(k string) string {
			if ctx.Request.Headers == nil {
				return ""
			}
			return ctx.Request.Headers.Get(k)
		})
	}
	if ctx.StreamInfo != nil {
		f.requestID = ctx.StreamInfo.RequestID
	}

	var parsedModel parsedModelRoute
	if ctx.Request != nil {
		parsedModel = parseModelEndpoint(ctx.Request.Method, ctx.Request.Path)
	}

	b := f.currentBundle(ctx)
	provider := f.resolveProvider(b)
	if provider == nil {
		f.sendAIError(ctx, 503, "route configuration warming", "server_error", "warming", nil)
		return voyhttp.StopIterationHeaders
	}
	route := provider.Match(ctx.Request)
	if route == nil && isRootLevelModelEndpoint(parsedModel.kind, f.apiPath) {
		route = matchDefaultV1Route(provider, ctx.Request)
	}
	if route == nil {
		f.sendAIError(ctx, 404, "no route match", "invalid_request_error", "no_route", nil)
		return voyhttp.StopIterationHeaders
	}
	// Share the matched route with the downstream router filter so both filters
	// always agree on the exact same route from the same RuntimeBundle.
	ctx.Route = route
	if route.AI == nil {
		return voyhttp.ContinueHeaders
	}
	f.route = route
	f.isAIRoute = true
	f.modelRoute = parsedModel

	var (
		authErr *aigw.AuthError
		vk      *aigw.VirtualKey
		id      aigw.RequestIdentity
		authed  bool
	)
	var snap *aigw.RuntimeSnapshot
	if b != nil {
		snap = b.AIGW
	}
	if snap == nil {
		f.sendAIError(ctx, 503, "ai gateway snapshot warming", "server_error", "warming", nil)
		return voyhttp.StopIterationHeaders
	}
	f.configGen = snap.Generation
	if parsedModel.kind != modelEndpointOllamaVersion {
		if f.deps.RequireAuth || snap.VirtualKeys.Len() > 0 {
			vk, id, authErr = aigw.AuthenticateVirtualKeyHeaders(snap, b, ctx.Request.Headers.Get("Authorization"), ctx.Request.Headers.Get("X-Api-Key"))
			authed = true
		}
	}

	// /api/version is an unauthenticated Ollama capability probe (like /healthz);
	// all other model listing endpoints enforce VirtualKey auth + permissions.
	if parsedModel.kind == modelEndpointOllamaVersion {
		f.handleOllamaVersion(ctx)
		return voyhttp.StopIterationHeaders
	}

	if authed {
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

	if parsedModel.kind != modelEndpointNone && parsedModel.kind != modelEndpointOllamaShow {
		f.handleModelEndpoint(ctx, parsedModel)
		return voyhttp.StopIterationHeaders
	}

	if endStream {
		if parsedModel.kind == modelEndpointOllamaShow {
			f.handleOllamaShow(ctx)
			return voyhttp.StopIterationHeaders
		}
		f.sendAIError(ctx, 400, "request body is required for AI route", "invalid_request_error", "invalid_request", nil)
		return voyhttp.StopIterationHeaders
	}
	return voyhttp.ContinueHeaders
}

func (f *filter) DecodeData(ctx *voyhttp.StreamContext, _ []byte, endStream bool) voyhttp.FilterDataStatus {
	if !endStream || f.route == nil || f.route.AI == nil {
		return voyhttp.ContinueData
	}
	if f.modelRoute.kind == modelEndpointOllamaShow {
		f.handleOllamaShow(ctx)
		return voyhttp.StopIterationData
	}

	if f.deps.Metrics != nil && f.deps.Metrics.ActiveRequests != nil {
		f.deps.Metrics.ActiveRequests.Inc()
		f.activeHeld = true
	}

	b := f.currentBundle(ctx)
	if b == nil || b.AIGW == nil {
		f.sendAIError(ctx, 503, "ai gateway snapshot warming", "server_error", "warming", nil)
		return voyhttp.StopIterationData
	}

	var maxDepth, maxModelLen int
	if f.deps.Security != nil {
		maxDepth = f.deps.Security.MaxJSONDepth
		maxModelLen = f.deps.Security.MaxModelLength
	}
	f.downstreamProto = codec.DetectDownstreamProtocol(f.apiPath, func(k string) string {
		if ctx.Request == nil || ctx.Request.Headers == nil {
			return ""
		}
		return ctx.Request.Headers.Get(k)
	})
	meta, err := aigw.ParseRequestBodyForProtocol(f.downstreamProto, ctx.Request.Headers.Get("Content-Type"), ctx.Request.Body, maxDepth, maxModelLen)
	if err != nil {
		f.sendAIError(ctx, 400, err.Error(), "invalid_request_error", "invalid_request", nil)
		return voyhttp.StopIterationData
	}
	f.reqModel = meta.Model
	f.userPrompt = aigw.ExtractUserPrompt(ctx.Request.Body)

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

	// Preserve raw body before PII redaction so cache keys remain distinct per user input.
	if f.deps.Cache != nil && !meta.Stream {
		f.cacheReqBody = append([]byte(nil), ctx.Request.Body...)
	}

	// M10.2: Prompt Guardrails (PII redaction, prompt injection, ext_proc)
	if f.deps.Guardrails != nil && !f.deps.Guardrails.Empty() {
		var teamID, vkID string
		if f.identity != nil {
			teamID = f.identity.TeamID
			vkID = f.identity.VirtualKeyID
		}
		f.guardState = guardrails.NewRequestState(teamID, meta.Model, vkID)
		gRes, gErr := f.deps.Guardrails.CheckPrompt(ctx.RequestContext(), ctx.Request.Body, f.guardState)
		if gErr != nil {
			f.sendAIError(ctx, 503, "guardrail inspection failed: "+gErr.Error(), "server_error", "guardrail_error", nil)
			f.finalize()
			return voyhttp.StopIterationData
		}
		if gRes.Action == guardrails.ActionBlock {
			reason := gRes.Reason
			if reason == "" {
				reason = "request blocked by guardrail policy"
			}
			f.sendAIError(ctx, 400, reason, "invalid_request_error", "content_policy_violation", nil)
			f.finalize()
			return voyhttp.StopIterationData
		}
		if gRes.Action == guardrails.ActionModify && len(gRes.Body) > 0 {
			ctx.Request.Body = gRes.Body
			ctx.Request.Headers.Del("Content-Length")
			f.userPrompt = aigw.ExtractUserPrompt(ctx.Request.Body)
		}
	}

	// M10.3: Two-tier Exact + Semantic Response Cache lookup (tenant & protocol isolated, non-streaming, no PII)
	hasPII := f.guardState != nil && len(f.guardState.PlaceholderToRaw) > 0
	if f.deps.Cache != nil && !meta.Stream && !hasPII && !strings.Contains(strings.ToLower(ctx.Request.Headers.Get("Cache-Control")), "no-cache") {
		var teamID string
		if f.identity != nil {
			teamID = f.identity.TeamID
		}
		if hit, ok := f.deps.Cache.Lookup(ctx.RequestContext(), teamID, string(f.downstreamProto), meta.Model, f.cacheReqBody); ok {
			f.responseCode = nethttp.StatusOK
			extra := voyhttp.HeaderMap{
				"X-AIGW-Cache":      []string{"HIT"},
				"X-AIGW-Cache-Tier": []string{string(hit.Tier)},
			}
			ctx.SendLocalReplyWithHeaders(nethttp.StatusOK, "application/json", hit.Response, extra)
			if ctx.StreamInfo != nil {
				ctx.StreamInfo.ResponseCode = nethttp.StatusOK
			}
			f.finalize()
			return voyhttp.StopIterationData
		}
	}

	prefixHash := aigw.ExtractPromptPrefixHash(ctx.Request.Body, 512)

	var (
		primaryPool string
		fb          *aigw.FallbackPolicy
		plan        []aigw.AttemptCandidate
		rgCtx       *aigw.RouteGroupContext
		rlPolicies  []*aigw.RateLimitPolicy
		qPolicies   []*aigw.QuotaPolicy
		missingPol  string
		planErr     error
		rgPrepared  *preparedRouteGroup
		snapGen     uint64
	)

	// Lock-free read from the SAME per-request immutable RuntimeBundle captured
	// at DecodeHeaders so auth, rate-limits, quotas, RouteGroup, pools, and
	// fallback policies all come from one coherent Generation.
	snap := b.AIGW
	snapGen = snap.Generation
	if f.deps.Policy != nil {
		rlPolicies, missingPol = f.collectRateLimits(snap, aiRoute)
		if missingPol == "" {
			qPolicies, missingPol = f.collectQuotas(snap, aiRoute)
		}
	}
	if missingPol == "" {
		rgPrepared = f.prepareRouteGroup(snap, meta.Model)
		if rgPrepared == nil {
			primaryPool = aigw.ResolveRoutePool(aiRoute, meta.Model)
			if aiRoute.FallbackPolicy != "" {
				fb, _ = snap.Fallbacks.Get(aiRoute.FallbackPolicy)
			}
			plan, planErr = aigw.BuildAttemptPlan(snap, f.deps.Selector, f.deps.Cooldown, aiRoute, meta.Model, primaryPool, fb)
		}
	}
	f.configGen = snapGen

	// Fail-Closed: never bypass rate-limit or quota enforcement if a referenced
	// policy is missing (e.g. rejected during Delta single-resource isolation).
	if missingPol != "" {
		f.sendAIError(ctx, 503, fmt.Sprintf("referenced policy %q is unavailable", missingPol), "server_error", "policy_unavailable", nil)
		f.finalize()
		return voyhttp.StopIterationData
	}

	if rgPrepared != nil {
		rgPlan, rgContext, rgStatus, rgErrMsg, rgErrCode := f.executeRouteGroupPlan(ctx, rgPrepared, meta.Model, meta.Stream, prefixHash)
		if rgStatus != 0 {
			f.sendAIError(ctx, rgStatus, rgErrMsg, "invalid_request_error", rgErrCode, nil)
			return voyhttp.StopIterationData
		}
		plan = rgPlan
		rgCtx = rgContext
		if len(plan) > 0 {
			primaryPool = plan[0].Pool
		}
	} else {
		if planErr != nil {
			f.sendAIError(ctx, 503, planErr.Error(), "server_error", "no_upstream", nil)
			return voyhttp.StopIterationData
		}

		if meta.Stream {
			streamPlan := make([]aigw.AttemptCandidate, 0, len(plan))
			for _, cand := range plan {
				if cand.SupportsStreaming {
					streamPlan = append(streamPlan, cand)
				}
			}
			if len(streamPlan) == 0 {
				f.sendAIError(ctx, 400, "streaming is not supported by the selected provider", "invalid_request_error", "streaming_not_supported", nil)
				return voyhttp.StopIterationData
			}
			plan = streamPlan
		}
	}

	resID := fmt.Sprintf("res-%d-%d", time.Now().UnixNano(), reservationSeq.Add(1))
	f.reservationID = resID
	var estTokens int64
	var softBreached bool

	if f.deps.Policy != nil {
		primaryProvider := plan[0].Provider

		// 1. QPM & Concurrency checks
		for _, pol := range rlPolicies {
			scopeKey := f.scopeKeyFor(pol.Scope, meta.Model, primaryProvider)
			if pol.QPM != nil {
				allowed, retryAfter, err := f.deps.Policy.CheckQPM(ctx.RequestContext(), pol, scopeKey)
				if err != nil {
					f.sendAIError(ctx, 503, "policy backend unavailable", "server_error", "policy_backend_unavailable", nil)
					f.finalize()
					return voyhttp.StopIterationData
				}
				if !allowed {
					f.deps.Metrics.RecordRateLimited(pol.Scope)
					f.sendAIError(ctx, 429, "QPM rate limit exceeded", "rate_limit_error", "rate_limit_exceeded", retryAfterHeader(retryAfter))
					f.finalize()
					return voyhttp.StopIterationData
				}
			}
			if pol.Concurrency != nil {
				lease, allowed, err := f.deps.Policy.AcquireConcurrency(ctx.RequestContext(), pol, scopeKey, 60*time.Second)
				if err != nil {
					f.sendAIError(ctx, 503, "policy backend unavailable", "server_error", "policy_backend_unavailable", nil)
					f.finalize()
					return voyhttp.StopIterationData
				}
				if !allowed {
					f.deps.Metrics.RecordRateLimited(pol.Scope)
					f.sendAIError(ctx, 429, "concurrency limit exceeded", "rate_limit_error", "concurrency_exceeded", nil)
					f.finalize()
					return voyhttp.StopIterationData
				}
				if lease != nil {
					f.concLeases = append(f.concLeases, lease)
				}
			}
		}

		// 2. TPM reservation (cache token estimate per strategy to avoid repeated JSON decoding)
		estByStrategy := make(map[aigw.TokenEstimationStrategy]int64, 2)
		estimateFor := func(strat aigw.TokenEstimationStrategy) int64 {
			if v, ok := estByStrategy[strat]; ok {
				return v
			}
			v := aigw.EstimateRequestTokens(ctx.Request.Body, strat, 0)
			estByStrategy[strat] = v
			return v
		}
		for _, pol := range rlPolicies {
			if pol.TPM == nil {
				continue
			}
			scopeKey := f.scopeKeyFor(pol.Scope, meta.Model, primaryProvider)
			est := estimateFor(pol.Estimation)
			if est > estTokens {
				estTokens = est
			}
			res, allowed, retryAfter, err := f.deps.Policy.ReserveTPM(ctx.RequestContext(), pol, scopeKey, resID+":"+pol.Name, est)
			if err != nil {
				f.sendAIError(ctx, 503, "policy backend unavailable", "server_error", "policy_backend_unavailable", nil)
				f.finalize()
				return voyhttp.StopIterationData
			}
			if !allowed {
				f.deps.Metrics.RecordRateLimited(pol.Scope)
				f.sendAIError(ctx, 429, "TPM rate limit exceeded", "rate_limit_error", "tpm_limit_exceeded", retryAfterHeader(retryAfter))
				f.finalize()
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
				estTokens = estimateFor(aigw.EstimationCharsDiv4)
			}
			estAmount := aigw.EstimateQuotaAmount(pol.Unit, estTokens)
			scopeKey := "global"
			if f.identity != nil && f.identity.TeamID != "" {
				scopeKey = f.identity.TeamID
			}
			qRes, allowed, err := f.deps.Policy.ReserveQuota(ctx.RequestContext(), pol, scopeKey, resID+":"+pol.Name, estAmount, now)
			if err != nil {
				f.sendAIError(ctx, 503, "policy backend unavailable", "server_error", "policy_backend_unavailable", nil)
				f.finalize()
				return voyhttp.StopIterationData
			}
			if !allowed {
				f.deps.Metrics.RecordQuotaRejected()
				f.sendAIError(ctx, 429, "quota exceeded", "insufficient_quota", "quota_exceeded", nil)
				f.finalize()
				return voyhttp.StopIterationData
			}
			if qRes != nil {
				if qRes.SoftBreached {
					softBreached = true
					f.deps.Metrics.RecordQuotaSoftLimit()
				}
				f.quotaRes = append(f.quotaRes, qRes)
				if !f.reserveEmitted {
					f.reserveEmitted = true
					f.reservedCurr = qRes.Currency
					if qRes.Unit == aigw.UnitMicros {
						f.reservedMicros = qRes.Estimated
					}
					if f.deps.BillingReporter != nil {
						var estPtr *int64
						if qRes.Unit == aigw.UnitMicros {
							v := qRes.Estimated
							estPtr = &v
						}
						_ = f.deps.BillingReporter.PublishBilling(aigw.BuildBillingEvent(aigw.BillingEventInput{
							RequestUUID:           f.requestUUID,
							RequestID:             f.requestID,
							ReservationID:         resID,
							Identity:              f.identity,
							EventType:             aigwv1.BillingEventType_BILLING_RESERVE,
							Currency:              qRes.Currency,
							EstimatedAmountMicros: estPtr,
							Usage: aigw.Usage{
								TotalTokens:    estTokens,
								Source:         aigw.TokenUsageEstimated,
								PricingVersion: "m4-local-estimate",
							},
							ConfigGeneration: snapGen,
							NodeID:           f.deps.NodeID,
						}))
					}
				}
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

	// Pre-capture only the tiny set of ProviderPools and credential bytes needed
	// by this request's planned candidates so attemptExecutor never retains a
	// reference to the full RuntimeBundle across long-lived LLM streams.
	capturedPools := make(map[string]*aigw.ProviderPool, len(plan))
	capturedCreds := make(map[string][]byte, len(plan))
	capturePoolAndCred := func(poolName, credName string) {
		if poolName != "" {
			if _, ok := capturedPools[poolName]; !ok {
				if p, ok := snap.Pools.Get(poolName); ok && p != nil {
					capturedPools[poolName] = p
				}
			}
		}
		if credName != "" && b != nil {
			if _, ok := capturedCreds[credName]; !ok {
				if raw, _, ok := b.GetGeneric(credName); ok && len(raw) > 0 {
					capturedCreds[credName] = raw
				}
			}
		}
	}
	for _, cand := range plan {
		capturePoolAndCred(cand.Pool, cand.CredentialSecret)
	}
	if rgCtx != nil {
		for _, src := range rgCtx.Sources {
			capturePoolAndCred(src.Pool, src.CredentialSecret)
		}
	}

	aiCtx := &aigw.RequestContext{
		Identity:             f.identity,
		VirtualKey:           f.vk,
		RequestUUID:          f.requestUUID,
		RequestID:            f.requestID,
		NodeID:               f.deps.NodeID,
		APIPath:              f.apiPath,
		StartedAt:            f.startedAt,
		RouteName:            f.route.Name,
		RequestedModel:       meta.Model,
		PrefixHash:           prefixHash,
		DownstreamProtocol:   f.downstreamProto,
		StreamRequested:      meta.Stream,
		PrimaryPool:          primaryPool,
		FallbackPolicy:       fb,
		Plan:                 plan,
		RouteGroup:           rgCtx,
		AllowRetryPost:       allowRetryPost,
		IdempotencyKey:       idemKey,
		ReservationID:        resID,
		ReservedAmountMicros: f.reservedMicros,
		ReservedCurrency:     f.reservedCurr,
		EstimatedTokens:      estTokens,
		SoftLimitBreached:    softBreached,
		ConfigGeneration:     snapGen,
		Executor: &attemptExecutor{
			req:            ctx.Request,
			requestedModel: meta.Model,
			rewrite:        rewrite,
			pools:          capturedPools,
			creds:          capturedCreds,
			cooldown:       f.deps.Cooldown,
			metrics:        f.deps.Metrics,
		},
	}
	f.aiCtx = aiCtx
	ctx.Metadata[aigw.RequestContextKey] = aiCtx
	return voyhttp.ContinueData
}

func (f *filter) EncodeHeaders(ctx *voyhttp.StreamContext, _ voyhttp.HeaderMap, _ bool) voyhttp.FilterHeadersStatus {
	if ctx.Response != nil {
		f.responseCode = ctx.Response.StatusCode
		if !f.startedAt.IsZero() && f.ttfb == 0 {
			f.ttfb = time.Since(f.startedAt)
			if f.isAIRoute && ctx.Response.StatusCode >= 200 && ctx.Response.StatusCode < 300 {
				f.deps.Metrics.ObserveTTFB(f.ttfb)
			}
		}
	}
	if ctx.StreamInfo != nil && ctx.StreamInfo.FailureReason != "" {
		f.failureReason = ctx.StreamInfo.FailureReason
	}
	if f.aiCtx != nil && ctx.Response != nil {
		upstreamProto := f.aiCtx.UpstreamProtocol
		if upstreamProto == "" {
			upstreamProto = f.downstreamProto
		}
		if ctx.Response.BodyStream != nil {
			f.streaming = true
			f.streamed = true
			f.aiCtx.Streamed = true
			f.aiCtx.TTFB = f.ttfb
			var reqBody []byte
			if ctx.Request != nil {
				reqBody = ctx.Request.Body
			}
			f.sseParser = aigw.NewSSEParser(reqBody)
			if upstreamProto != f.downstreamProto {
				f.streamAdapter = codec.NewStreamAdapter(upstreamProto, f.downstreamProto)
				ctx.Response.Headers.Set("Content-Type", "text/event-stream")
				ctx.Response.Headers.Del("Content-Length")
			}
			if f.deps.Metrics != nil && f.deps.Metrics.StreamActive != nil {
				f.deps.Metrics.StreamActive.Inc()
				f.streamActiveHeld = true
			}
			return voyhttp.ContinueHeaders
		}
		hasBillable := false
		for _, a := range f.aiCtx.Attempts {
			if a.Billable {
				hasBillable = true
				break
			}
		}
		origBody := ctx.Response.Body
		origStatus := ctx.Response.StatusCode
		if upstreamProto != f.downstreamProto && origStatus >= 200 && origStatus < 300 {
			converted, tc, convErr := codec.ConvertReply(upstreamProto, f.downstreamProto, origStatus, origBody)
			if convErr == nil {
				ctx.Response.Body = converted
				ctx.Response.Headers.Set("Content-Type", "application/json")
				ctx.Response.Headers.Del("Content-Length")
				if tc.Found {
					f.aiCtx.Usage = aigw.Usage{
						PromptTokens:        tc.PromptTokens,
						CompletionTokens:    tc.CompletionTokens,
						TotalTokens:         tc.TotalTokens,
						CachedInputTokens:   tc.CachedInputTokens,
						CacheCreationTokens: tc.CacheCreationTokens,
						ReasoningTokens:     tc.ReasoningTokens,
						Source:              aigw.TokenUsageUpstream,
						PricingVersion:      "m3-local-estimate",
					}
				} else {
					f.aiCtx.Usage = aigw.ExtractUsageForProtocol(upstreamProto, origStatus, origBody, hasBillable)
				}
			} else {
				ctx.Response.StatusCode = 502
				f.responseCode = 502
				f.failureReason = "codec_convert_error"
				ctx.Response.Body = aigw.OpenAIErrorBody(convErr.Error(), "server_error", "protocol_conversion_error")
				ctx.Response.Headers.Set("Content-Type", "application/json")
				ctx.Response.Headers.Del("Content-Length")
				f.aiCtx.Usage = aigw.ExtractUsageForProtocol(upstreamProto, origStatus, origBody, hasBillable)
			}
		} else {
			if upstreamProto != f.downstreamProto && origStatus >= 400 && len(origBody) > 0 {
				if translated := codec.TranslateErrorBody(upstreamProto, f.downstreamProto, origStatus, origBody); len(translated) > 0 {
					ctx.Response.Body = translated
					ctx.Response.Headers.Set("Content-Type", "application/json")
					ctx.Response.Headers.Del("Content-Length")
				}
			}
			f.aiCtx.Usage = aigw.ExtractUsageForProtocol(upstreamProto, origStatus, origBody, hasBillable)
		}
		// M10.2: Non-streaming Response Guardrails (reversible PII restore, output moderation)
		if f.deps.Guardrails != nil && !f.deps.Guardrails.Empty() && ctx.Response.StatusCode >= 200 && ctx.Response.StatusCode < 300 {
			gRes, gErr := f.deps.Guardrails.CheckResponse(ctx.RequestContext(), ctx.Response.Body, f.guardState)
			if gErr != nil {
				ctx.Response.StatusCode = 503
				f.responseCode = 503
				f.failureReason = "guardrail_error"
				ctx.Response.Body = aigw.OpenAIErrorBody("guardrail response inspection failed", "server_error", "guardrail_error")
				ctx.Response.Headers.Set("Content-Type", "application/json")
				ctx.Response.Headers.Del("Content-Length")
			} else if gRes.Action == guardrails.ActionBlock {
				ctx.Response.StatusCode = 403
				f.responseCode = 403
				f.failureReason = "content_policy_violation"
				reason := gRes.Reason
				if reason == "" {
					reason = "response blocked by guardrail policy"
				}
				ctx.Response.Body = aigw.OpenAIErrorBody(reason, "invalid_request_error", "content_policy_violation")
				ctx.Response.Headers.Set("Content-Type", "application/json")
				ctx.Response.Headers.Del("Content-Length")
			} else if gRes.Action == guardrails.ActionModify && len(gRes.Body) > 0 {
				ctx.Response.Body = gRes.Body
				ctx.Response.Headers.Del("Content-Length")
			}
		}
		// M10.3: Populate Exact + Semantic Cache on non-streaming 2xx responses (skip if PII was redacted/restored)
		hasPIIResp := f.guardState != nil && len(f.guardState.PlaceholderToRaw) > 0
		if f.deps.Cache != nil && !hasPIIResp && len(f.cacheReqBody) > 0 && ctx.Response.StatusCode >= 200 && ctx.Response.StatusCode < 300 &&
			!strings.Contains(strings.ToLower(ctx.Request.Headers.Get("Cache-Control")), "no-store") {
			var teamID string
			if f.identity != nil {
				teamID = f.identity.TeamID
			}
			f.deps.Cache.Store(ctx.RequestContext(), teamID, string(f.downstreamProto), f.reqModel, f.cacheReqBody, ctx.Response.Body, f.aiCtx.Usage.TotalTokens)
			ctx.Response.Headers.Set("X-AIGW-Cache", "MISS")
		}
		f.aiCtx.TTFB = f.ttfb
		f.finalize()
	}
	return voyhttp.ContinueHeaders
}

// TransformEncodeData feeds upstream chunks to the SSE usage parser and runs
// incremental cross-protocol SSE conversion when downstream != upstream.
func (f *filter) TransformEncodeData(ctx *voyhttp.StreamContext, data []byte, endStream bool) ([]byte, error) {
	if !f.streaming {
		return data, nil
	}
	if f.streamBlocked {
		if endStream {
			f.finishStreaming(ctx)
		}
		return nil, nil
	}
	if len(data) > 0 && f.sseParser != nil {
		f.sseParser.Feed(data)
	}
	out := data
	var err error
	if f.streamAdapter != nil {
		out, err = f.streamAdapter.Transform(data, endStream)
	}
	if err == nil && f.deps.Guardrails != nil && !f.deps.Guardrails.Empty() {
		gRes, gErr := f.deps.Guardrails.CheckStreamChunk(ctx.RequestContext(), out, endStream, f.guardState)
		if gErr != nil {
			err = gErr
		} else if gRes.Action == guardrails.ActionBlock {
			reason := gRes.Reason
			if reason == "" {
				reason = "stream blocked by guardrail policy"
			}
			out = []byte(fmt.Sprintf("event: error\ndata: %s\n\n", aigw.OpenAIErrorBody(reason, "invalid_request_error", "content_policy_violation")))
			f.failureReason = "content_policy_violation"
			f.streamBlocked = true
		} else if gRes.Action == guardrails.ActionModify {
			out = gRes.Body
		}
	}
	if endStream {
		f.finishStreaming(ctx)
	}
	return out, err
}

func (f *filter) EncodeTrailers(ctx *voyhttp.StreamContext, _ voyhttp.HeaderMap) voyhttp.FilterTrailersStatus {
	if f.streaming {
		f.finishStreaming(ctx)
	}
	return voyhttp.ContinueTrailers
}

func (f *filter) finishStreaming(ctx *voyhttp.StreamContext) {
	if !f.streaming {
		return
	}
	f.streaming = false
	if f.streamActiveHeld {
		f.streamActiveHeld = false
		if f.deps.Metrics != nil && f.deps.Metrics.StreamActive != nil {
			f.deps.Metrics.StreamActive.Dec()
		}
	}
	if ctx != nil && ctx.StreamInfo != nil && ctx.StreamInfo.FailureReason != "" {
		f.failureReason = ctx.StreamInfo.FailureReason
	}
	if f.aiCtx != nil {
		switch f.failureReason {
		case "client_canceled":
			f.aiCtx.ClientCanceled = true
			f.aiCtx.StreamAborted = true
			f.deps.Metrics.RecordStreamCancel()
		case "upstream_stream_error":
			f.aiCtx.StreamAborted = true
		}
		if f.sseParser != nil {
			res := f.sseParser.Finish(f.aiCtx.StreamAborted || f.aiCtx.ClientCanceled)
			f.aiCtx.Usage = res.Usage
			f.aiCtx.FirstTokenAt = res.FirstTokenAt
			f.aiCtx.LastTokenAt = res.LastTokenAt
			if !res.FirstTokenAt.IsZero() && !f.startedAt.IsZero() {
				ttft := res.FirstTokenAt.Sub(f.startedAt)
				if ttft > 0 {
					f.deps.Metrics.ObserveTTFT(ttft)
				}
				if !res.LastTokenAt.IsZero() && res.LastTokenAt.After(res.FirstTokenAt) && res.Usage.CompletionTokens > 1 {
					tpot := res.LastTokenAt.Sub(res.FirstTokenAt) / time.Duration(res.Usage.CompletionTokens-1)
					if tpot > 0 {
						f.deps.Metrics.ObserveTPOT(tpot)
					}
				}
			}
		}
	}
	f.finalize()
}

func (f *filter) OnDestroy() {
	if f.streamAdapter != nil {
		f.streamAdapter.Close()
		f.streamAdapter = nil
	}
	if f.streaming {
		f.finishStreaming(nil)
	}
	f.finalize()
	if f.streamActiveHeld {
		f.streamActiveHeld = false
		if f.deps.Metrics != nil && f.deps.Metrics.StreamActive != nil {
			f.deps.Metrics.StreamActive.Dec()
		}
	}
	if f.activeHeld {
		f.activeHeld = false
		if f.deps.Metrics != nil && f.deps.Metrics.ActiveRequests != nil {
			f.deps.Metrics.ActiveRequests.Dec()
		}
	}
}

// finalize settles or releases all leases and reservations and emits terminal
// UsageReport and BillingEvent exactly once, using a fresh background context.
func (f *filter) finalize() {
	f.finOnce.Do(func() {
		// M10.3: Feed per-attempt EWMA latency & error stats into AdaptiveTracker
		if f.deps.Adaptive != nil && f.aiCtx != nil {
			for _, a := range f.aiCtx.Attempts {
				lat := a.Latency
				if f.aiCtx.TTFB > 0 && a.StatusCode >= 200 && a.StatusCode < 300 {
					lat = f.aiCtx.TTFB
				}
				isErr := a.Error != "" || a.StatusCode == 0 || a.StatusCode == 429 || a.StatusCode >= 500
				f.deps.Adaptive.Record(a.Pool, a.Target, f.reqModel, lat, isErr)
			}
		}

		finCtx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()

		// 1. Determine settlement state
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

		// 2. Release concurrency leases & settle/release TPM/Quota in policy engine
		if f.deps.Policy != nil && (len(f.concLeases) > 0 || len(f.tpmRes) > 0 || len(f.quotaRes) > 0) {
			for _, lease := range f.concLeases {
				_ = f.deps.Policy.ReleaseConcurrency(finCtx, lease)
			}
			for _, res := range f.tpmRes {
				switch state {
				case policy.QuotaSettled:
					_ = f.deps.Policy.SettleTPM(finCtx, res, actualTokens)
				case policy.QuotaReleased:
					_ = f.deps.Policy.ReleaseTPM(finCtx, res)
				case policy.QuotaUnknown:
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
		}

		// 3. Emit terminal BillingEvent if a RESERVE was emitted
		if f.reserveEmitted && f.deps.BillingReporter != nil {
			var evType aigwv1.BillingEventType
			var reason string
			switch state {
			case policy.QuotaSettled:
				evType = aigwv1.BillingEventType_BILLING_SETTLE
				reason = "settled"
			case policy.QuotaUnknown:
				evType = aigwv1.BillingEventType_BILLING_UNKNOWN
				reason = f.failureReason
				if reason == "" {
					reason = "uncertain_outcome"
				}
			default:
				evType = aigwv1.BillingEventType_BILLING_RELEASE
				reason = f.failureReason
				if reason == "" {
					reason = "released"
				}
			}
			var usage aigw.Usage
			var attempts []aigw.AttemptRecord
			var idemKey string
			var billingUpstreamModel string
			if f.aiCtx != nil {
				usage = f.aiCtx.Usage
				attempts = f.aiCtx.Attempts
				idemKey = f.aiCtx.IdempotencyKey
				if len(f.aiCtx.Plan) > 0 {
					idx := len(f.aiCtx.Attempts) - 1
					if idx < 0 {
						idx = 0
					}
					if idx < len(f.aiCtx.Plan) {
						billingUpstreamModel = f.aiCtx.Plan[idx].UpstreamModel
					}
				}
			}
			var actualPtr *int64
			if evType == aigwv1.BillingEventType_BILLING_SETTLE && f.reservedCurr != "" {
				v := aigw.EstimateQuotaAmount(aigw.UnitMicros, actualTokens)
				actualPtr = &v
			}
			_ = f.deps.BillingReporter.PublishBilling(aigw.BuildBillingEvent(aigw.BillingEventInput{
				RequestUUID:        f.requestUUID,
				RequestID:          f.requestID,
				ReservationID:      f.reservationID,
				IdempotencyKey:     idemKey,
				Identity:           f.identity,
				EventType:          evType,
				Currency:           f.reservedCurr,
				ActualAmountMicros: actualPtr,
				Usage:              usage,
				UpstreamModel:      billingUpstreamModel,
				Attempts:           attempts,
				Reason:             reason,
				ConfigGeneration:   f.configGen,
				NodeID:             f.deps.NodeID,
			}))
		}

		// 3b. Finalize RouteGroup telemetry, speed, affinity & trace ring unconditionally
		routeTraceJSON := f.finalizeRouteGroup()

		// 4. Emit UsageReport for every AI route request (including local 400/401/403/429/503 rejects)
		if f.isAIRoute && f.deps.UsageReporter != nil {
			var upstreamModel string
			var usage aigw.Usage
			var attempts []aigw.AttemptRecord
			if f.aiCtx != nil {
				usage = f.aiCtx.Usage
				attempts = f.aiCtx.Attempts
				if len(f.aiCtx.Plan) > 0 {
					idx := len(f.aiCtx.Attempts) - 1
					if idx < 0 {
						idx = 0
					}
					if idx < len(f.aiCtx.Plan) {
						upstreamModel = f.aiCtx.Plan[idx].UpstreamModel
					}
				}
			}
			var dur time.Duration
			if !f.startedAt.IsZero() {
				dur = time.Since(f.startedAt)
			}
			var ttft, tpot time.Duration
			if f.aiCtx != nil && !f.aiCtx.FirstTokenAt.IsZero() && !f.startedAt.IsZero() {
				if d := f.aiCtx.FirstTokenAt.Sub(f.startedAt); d > 0 {
					ttft = d
				}
				if !f.aiCtx.LastTokenAt.IsZero() && f.aiCtx.LastTokenAt.After(f.aiCtx.FirstTokenAt) && usage.CompletionTokens > 1 {
					tpot = f.aiCtx.LastTokenAt.Sub(f.aiCtx.FirstTokenAt) / time.Duration(usage.CompletionTokens-1)
				}
			}
			_ = f.deps.UsageReporter.ReportUsage(aigw.BuildUsageReport(aigw.UsageReportInput{
				RequestUUID:      f.requestUUID,
				RequestID:        f.requestID,
				NodeID:           f.deps.NodeID,
				Duration:         dur,
				TTFB:             f.ttfb,
				TTFT:             ttft,
				TPOT:             tpot,
				Identity:         f.identity,
				RequestedModel:   f.reqModel,
				UpstreamModel:    upstreamModel,
				APIPath:          f.apiPath,
				ResponseCode:     f.responseCode,
				FailureReason:    f.failureReason,
				Usage:            usage,
				ConfigGeneration: f.configGen,
				Attempts:         attempts,
				Streamed:         f.streamed,
				RouteTraceJSON:   routeTraceJSON,
				UserPrompt:       f.userPrompt,
			}))
		}
	})
}

func (f *filter) collectRateLimits(snap *aigw.RuntimeSnapshot, aiRoute *config.AIRouteConfig) ([]*aigw.RateLimitPolicy, string) {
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
		pol, ok := snap.RateLimits.Get(name)
		if !ok || pol == nil {
			return nil, name
		}
		out = append(out, pol)
	}
	return out, ""
}

func (f *filter) collectQuotas(snap *aigw.RuntimeSnapshot, aiRoute *config.AIRouteConfig) ([]*aigw.QuotaPolicy, string) {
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
		pol, ok := snap.Quotas.Get(name)
		if !ok || pol == nil {
			return nil, name
		}
		out = append(out, pol)
	}
	return out, ""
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
	f.responseCode = status
	f.failureReason = code
	var body []byte
	if f.downstreamProto == codec.ProtocolAnthropicMessages {
		body, _ = json.Marshal(map[string]any{
			"type": "error",
			"error": map[string]any{
				"type":    errType,
				"message": msg,
			},
		})
	} else {
		body = aigw.OpenAIErrorBody(msg, errType, code)
	}
	ctx.SendLocalReplyWithHeaders(status, "application/json", body, extra)
	if ctx.StreamInfo != nil {
		ctx.StreamInfo.ResponseCode = status
		ctx.StreamInfo.FailureReason = code
	}
}

type staticCredLookup map[string][]byte

func (m staticCredLookup) GetGeneric(name string) ([]byte, uint64, bool) {
	raw, ok := m[name]
	if !ok || len(raw) == 0 {
		return nil, 0, false
	}
	return append([]byte(nil), raw...), 0, true
}

type attemptExecutor struct {
	req            *voyhttp.Request
	requestedModel string
	rewrite        aigw.RouteRewriteConfig
	pools          map[string]*aigw.ProviderPool
	creds          staticCredLookup
	cooldown       *aigw.CooldownTracker
	metrics        *aigw.Metrics
}

func (e *attemptExecutor) BuildRequest(cand aigw.AttemptCandidate, attempt int, idempotencyKey string, hostAuthority string) (*nethttp.Request, error) {
	return aigw.BuildUpstreamAttemptRequest(e.req, e.creds, cand, e.requestedModel, e.rewrite, attempt, idempotencyKey, hostAuthority)
}

func (e *attemptExecutor) ShouldCooldown(cand aigw.AttemptCandidate, statusCode int) (bool, time.Duration, aigw.CooldownScope) {
	pool, ok := e.pools[cand.Pool]
	if !ok || pool == nil || pool.Cooldown == nil {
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
