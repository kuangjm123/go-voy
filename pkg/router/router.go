// Package router implements the HTTP router filter: route matching, host
// selection and request forwarding. It maps to source/common/router and the
// envoy.filters.http.router extension.
package router

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	nethttp "net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"go-voy/pkg/aigw"
	"go-voy/pkg/aigw/codec"
	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/stats"
	"go-voy/pkg/upstream"
)

type filterStats struct {
	upstreamRqTotal *stats.Counter
	upstreamRqRetry *stats.Counter
	upstreamRqError *stats.Counter
	upstreamRqTime  *stats.Histogram
}

// ConfigSnapshotView is an optional per-request immutable config snapshot
// attached to StreamContext.ConfigSnapshot (implemented by *bundle.RuntimeBundle).
// Keeping this interface local avoids an import cycle with pkg/bundle.
type ConfigSnapshotView interface {
	RouteProvider(name string) *Provider
	Cluster(name string) *upstream.Cluster
}

// NewFactory creates a router filter factory for a static inline route provider.
func NewFactory(cm *upstream.Manager, provider *Provider, scope *stats.Scope, defaultTimeout time.Duration) voyhttp.FilterFactory {
	return newFactory(cm, provider, "", scope, defaultTimeout)
}

// NewBundleFactory creates a router filter factory that reads routes and
// upstream clusters purely from the per-request immutable ConfigSnapshotView
// attached to StreamContext.
func NewBundleFactory(routeConfigName string, scope *stats.Scope, defaultTimeout time.Duration) voyhttp.FilterFactory {
	return newFactory(nil, nil, routeConfigName, scope, defaultTimeout)
}

func newFactory(cm *upstream.Manager, staticProvider *Provider, routeConfigName string, scope *stats.Scope, defaultTimeout time.Duration) voyhttp.FilterFactory {
	if defaultTimeout <= 0 {
		defaultTimeout = 15 * time.Second
	}
	st := &filterStats{
		upstreamRqTotal: scope.Counter("upstream_rq_total"),
		upstreamRqRetry: scope.Counter("upstream_rq_retry"),
		upstreamRqError: scope.Counter("upstream_rq_error"),
		upstreamRqTime:  scope.Histogram("upstream_rq_time"),
	}
	return func() voyhttp.StreamFilter {
		return &filter{
			cm:              cm,
			staticProvider:  staticProvider,
			routeConfigName: routeConfigName,
			defaultTimeout:  defaultTimeout,
			stats:           st,
		}
	}
}

type filter struct {
	voyhttp.PassThroughFilter

	cm              *upstream.Manager
	staticProvider  *Provider
	routeConfigName string
	defaultTimeout  time.Duration
	stats           *filterStats

	route     *Route
	forwarded bool
}

func (f *filter) resolveProvider(ctx *voyhttp.StreamContext) *Provider {
	if f.routeConfigName != "" {
		if ctx != nil {
			if snap, ok := ctx.ConfigSnapshot.(ConfigSnapshotView); ok && snap != nil {
				return snap.RouteProvider(f.routeConfigName)
			}
		}
		return nil
	}
	return f.staticProvider
}

func (f *filter) resolveCluster(ctx *voyhttp.StreamContext, name string) *upstream.Cluster {
	if ctx != nil {
		if snap, ok := ctx.ConfigSnapshot.(ConfigSnapshotView); ok && snap != nil {
			return snap.Cluster(name)
		}
	}
	if f.cm == nil {
		return nil
	}
	return f.cm.Get(name)
}

// DecodeHeaders matches a route and starts forwarding for header-only
// requests.
func (f *filter) DecodeHeaders(ctx *voyhttp.StreamContext, _ voyhttp.HeaderMap, endStream bool) voyhttp.FilterHeadersStatus {
	if f.forwarded {
		return voyhttp.StopIterationHeaders
	}
	if preMatched, ok := ctx.Route.(*Route); ok && preMatched != nil {
		f.route = preMatched
	} else {
		provider := f.resolveProvider(ctx)
		if provider == nil {
			f.localReply(ctx, 503, "route configuration warming")
			return voyhttp.StopIterationHeaders
		}
		f.route = provider.Match(ctx.Request)
		if f.route == nil {
			f.localReply(ctx, 404, "no route match")
			return voyhttp.StopIterationHeaders
		}
		ctx.Route = f.route
	}
	ctx.RouteMeta = &voyhttp.RouteMeta{
		RouteName:   f.route.Name,
		VirtualHost: f.route.VirtualHost,
		Cluster:     f.route.Cluster,
		Timeout:     f.route.Timeout.Std(),
	}
	if ctx.StreamInfo != nil {
		ctx.StreamInfo.RouteName = f.route.Name
		ctx.StreamInfo.VirtualHost = f.route.VirtualHost
	}
	if endStream {
		f.forward(ctx)
		return voyhttp.StopIterationHeaders
	}
	return voyhttp.ContinueHeaders
}

// DecodeData forwards once the buffered body is complete.
func (f *filter) DecodeData(ctx *voyhttp.StreamContext, _ []byte, endStream bool) voyhttp.FilterDataStatus {
	if f.forwarded {
		return voyhttp.StopIterationData
	}
	if endStream {
		f.forward(ctx)
		return voyhttp.StopIterationData
	}
	return voyhttp.ContinueData
}

// DecodeTrailers forwards when the request ends with trailers.
func (f *filter) DecodeTrailers(ctx *voyhttp.StreamContext, _ voyhttp.HeaderMap) voyhttp.FilterTrailersStatus {
	f.forward(ctx)
	return voyhttp.StopIterationTrailers
}

// 转发编排
func (f *filter) forward(ctx *voyhttp.StreamContext) {
	if f.forwarded || ctx.Response != nil {
		return
	}
	f.forwarded = true
	if f.route == nil {
		f.localReply(ctx, 404, "no route match")
		return
	}
	if raw, ok := ctx.Metadata[aigw.RequestContextKey]; ok {
		if aiCtx, ok := raw.(*aigw.RequestContext); ok && aiCtx != nil {
			f.forwardAI(ctx, aiCtx)
			return
		}
	}

	cluster := f.resolveCluster(ctx, f.route.Cluster)
	// Decision phase complete; drop per-request config bundle reference before
	// entering potentially long-lived upstream I/O.
	ctx.ReleaseConfigSnapshot()
	if cluster == nil {
		f.localReply(ctx, 503, "no cluster "+f.route.Cluster)
		return
	}
	releaseCluster := cluster.BeginUse()
	defer releaseCluster()

	timeout := f.route.Timeout.Std()
	if timeout <= 0 {
		timeout = f.defaultTimeout
	}
	reqCtx := ctx.RequestContext()
	baseCtx, cancel := context.WithTimeout(reqCtx, timeout)
	defer cancel()

	retry := f.route.RetryPolicy
	maxRetries := 0
	perTry := time.Duration(0)
	retrySet := retrySet{}
	if retry != nil {
		maxRetries = int(retry.NumRetries)
		perTry = retry.PerTryTimeout.Std()
		retrySet = parseRetryOn(retry.RetryOn)
	}

	var lastErr error
	var lastStatus int
	attempts := 0
	start := time.Now()
	f.stats.upstreamRqTotal.Inc()

	for attempt := 1; attempt <= maxRetries+1; attempt++ {
		if baseCtx.Err() != nil {
			lastErr = baseCtx.Err()
			break
		}
		attempts = attempt
		if attempt > 1 {
			f.stats.upstreamRqRetry.Inc()
		}
		host := cluster.PickHost(&upstream.LBContext{Attempt: attempt})
		if host == nil {
			f.localReply(ctx, 503, "no healthy upstream")
			return
		}

		attemptCtx := baseCtx
		cancelAttempt := func() {}
		if perTry > 0 {
			attemptCtx, cancelAttempt = context.WithTimeout(baseCtx, perTry)
		}

		outreq, err := buildUpstreamRequest(ctx.Request, f.route, host, attempt)
		if err != nil {
			cancelAttempt()
			f.localReply(ctx, 400, "invalid request path")
			return
		}

		attemptStart := time.Now()
		resp, err := host.RoundTrip(attemptCtx, outreq)
		cancelAttempt()
		if err != nil {
			lastErr = err
			if baseCtx.Err() != nil {
				break
			}
			if attempt <= maxRetries && retrySet.connectFailure {
				continue
			}
			break
		}

		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			lastErr = err
			if baseCtx.Err() != nil {
				break
			}
			if attempt <= maxRetries && retrySet.reset {
				continue
			}
			break
		}

		lastStatus = resp.StatusCode
		if attempt <= maxRetries && retrySet.status5xx && resp.StatusCode >= 500 {
			continue
		}

		f.setResponse(ctx, resp, body, host, cluster, attempt, time.Since(attemptStart))
		f.stats.upstreamRqTime.Observe(float64(time.Since(start).Microseconds()) / 1000.0)
		if resp.StatusCode >= 500 {
			f.stats.upstreamRqError.Inc()
			if ctx.StreamInfo != nil {
				ctx.StreamInfo.FailureReason = fmt.Sprintf("upstream_%d", resp.StatusCode)
			}
		}
		return
	}

	// Every attempt failed or exhausted retries.
	f.stats.upstreamRqError.Inc()
	f.stats.upstreamRqTime.Observe(float64(time.Since(start).Microseconds()) / 1000.0)
	if ctx.StreamInfo != nil {
		ctx.StreamInfo.Attempts = attempts
	}
	code := 502
	reason := "upstream connect error"
	if errors.Is(reqCtx.Err(), context.Canceled) || errors.Is(lastErr, context.Canceled) {
		code = 499
		reason = "downstream request canceled"
	} else if errors.Is(lastErr, context.DeadlineExceeded) || errors.Is(lastErr, os.ErrDeadlineExceeded) || errors.Is(baseCtx.Err(), context.DeadlineExceeded) {
		code = 504
		reason = "upstream request timeout"
	} else if lastStatus >= 500 {
		code = lastStatus
		reason = fmt.Sprintf("upstream_%d", lastStatus)
	}
	f.localReply(ctx, code, reason)
}

func (f *filter) forwardAI(ctx *voyhttp.StreamContext, aiCtx *aigw.RequestContext) {
	if aiCtx.Executor == nil || len(aiCtx.Plan) == 0 {
		f.localReply(ctx, 503, "no eligible ai provider target")
		return
	}
	if aiCtx.RouteGroup != nil && aiCtx.RouteGroup.Engine != nil && aiCtx.RouteGroup.Group != nil {
		f.forwardRouteGroup(ctx, aiCtx)
		return
	}

	timeout := f.route.Timeout.Std()
	if aiCtx.FallbackPolicy != nil && aiCtx.FallbackPolicy.TotalTimeout > 0 {
		timeout = aiCtx.FallbackPolicy.TotalTimeout
	}
	if timeout <= 0 {
		timeout = f.defaultTimeout
	}

	reqCtx := ctx.RequestContext()
	baseCtx, cancel := context.WithTimeout(reqCtx, timeout)
	handoff := false
	defer func() {
		if !handoff {
			cancel()
		}
	}()

	var perTry time.Duration
	if aiCtx.FallbackPolicy != nil {
		perTry = aiCtx.FallbackPolicy.PerTryTimeout
	}

	var (
		lastErr         error
		lastResp        *nethttp.Response
		lastBody        []byte
		lastHost        *upstream.Host
		lastCluster     *upstream.Cluster
		lastLatency     time.Duration
		lastAPIStyle    string
		supplyExhausted bool
	)
	attempts := 0
	start := time.Now()
	f.stats.upstreamRqTotal.Inc()

	supplyExec, _ := aiCtx.Executor.(aigw.SupplyAwareExecutor)

	// Pre-resolve every planned cluster from the request's immutable config
	// snapshot, then release the snapshot reference BEFORE entering upstream
	// HTTP/SSE I/O so long-lived streams never pin historical bundle maps.
	planClusters := make([]*upstream.Cluster, len(aiCtx.Plan))
	for i, cand := range aiCtx.Plan {
		planClusters[i] = f.resolveCluster(ctx, cand.Cluster)
	}
	ctx.ReleaseConfigSnapshot()

	for i, cand := range aiCtx.Plan {
		if baseCtx.Err() != nil {
			lastErr = baseCtx.Err()
			break
		}
		attempt := i + 1
		attempts = attempt
		if attempt > 1 {
			f.stats.upstreamRqRetry.Inc()
		}

		// Supply-side per-attempt admission: if target is supply-limited,
		// skip it and fail over to the next candidate Target (never 429).
		var releaseSupply func(statusCode int, actualTokens int64, latency time.Duration, err error)
		if supplyExec != nil {
			var supplyOK bool
			var supplyReason string
			releaseSupply, supplyOK, supplyReason = supplyExec.AcquireSupplyAttempt(cand)
			if !supplyOK {
				supplyExhausted = true
				aiCtx.Attempts = append(aiCtx.Attempts, aigw.AttemptRecord{
					Attempt:      attempt,
					Provider:     cand.Provider,
					Cluster:      cand.Cluster,
					Pool:         cand.Pool,
					Target:       cand.Target,
					CredentialID: cand.CredentialSecret,
					Error:        supplyReason,
				})
				if i < len(aiCtx.Plan)-1 {
					aiCtx.FallbackReason = supplyReason
					aiCtx.Executor.RecordFallback(cand.Provider, aiCtx.Plan[i+1].Provider, supplyReason)
				}
				continue
			}
		}

		cluster := planClusters[i]
		if cluster == nil {
			if releaseSupply != nil {
				releaseSupply(0, 0, 0, fmt.Errorf("no cluster %s", cand.Cluster))
			}
			lastErr = fmt.Errorf("no cluster %s", cand.Cluster)
			aiCtx.Attempts = append(aiCtx.Attempts, aigw.AttemptRecord{
				Attempt:      attempt,
				Provider:     cand.Provider,
				Cluster:      cand.Cluster,
				Pool:         cand.Pool,
				Target:       cand.Target,
				CredentialID: cand.CredentialSecret,
				Error:        "cluster_unavailable",
			})
			aiCtx.Executor.RecordAttemptResult(cand.Provider, 0, lastErr)
			if !aiCanFallbackOnError(aiCtx, attempt, false, false, true) || i == len(aiCtx.Plan)-1 {
				break
			}
			next := aiCtx.Plan[i+1]
			aiCtx.FallbackReason = "cluster_unavailable"
			aiCtx.Executor.RecordFallback(cand.Provider, next.Provider, aiCtx.FallbackReason)
			continue
		}

		var (
			host           *upstream.Host
			resp           *nethttp.Response
			body           []byte
			latency        time.Duration
			err            error
			releaseCluster func()
		)
		if aiCtx.StreamRequested {
			host, resp, releaseCluster, latency, err = f.runOneAIAttemptStream(baseCtx, perTry, cluster, cand, aiCtx, attempt)
			if err == nil && resp.StatusCode >= 200 && resp.StatusCode < 300 && isSSEContentType(resp.Header.Get("Content-Type")) {
				aiCtx.Attempts = append(aiCtx.Attempts, aigw.AttemptRecord{
					Attempt:      attempt,
					Provider:     cand.Provider,
					Cluster:      cand.Cluster,
					Pool:         cand.Pool,
					Target:       cand.Target,
					CredentialID: cand.CredentialSecret,
					StatusCode:   resp.StatusCode,
					Latency:      latency,
					Billable:     true,
				})
				aiCtx.Executor.RecordAttemptResult(cand.Provider, resp.StatusCode, nil)
				streamStatus := resp.StatusCode
				streamLatency := latency
				wrapped := &handoffReadCloser{
					inner:   resp.Body,
					release: releaseCluster,
					cancel:  cancel,
					onClose: func() {
						if releaseSupply != nil {
							releaseSupply(streamStatus, aiCtx.Usage.TotalTokens, streamLatency, nil)
						}
						f.stats.upstreamRqTime.Observe(float64(time.Since(start).Microseconds()) / 1000.0)
					},
				}
				aiCtx.UpstreamProtocol = codec.ParseProtocol(cand.APIStyle)
				handoff = true
				f.setStreamResponse(ctx, resp, wrapped, host, cluster, attempt, latency)
				return
			}
			if err == nil {
				body, err = io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
				_ = resp.Body.Close()
				releaseCluster()
			}
		} else {
			host, resp, body, latency, err = f.runOneAIAttempt(baseCtx, perTry, cluster, cand, aiCtx, attempt)
		}
		if err != nil {
			if releaseSupply != nil {
				releaseSupply(0, 0, latency, err)
			}
			lastErr = err
			isTimeout := errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded)
			isCanceled := errors.Is(reqCtx.Err(), context.Canceled) || errors.Is(err, context.Canceled)
			isReset := resp != nil
			aiCtx.Attempts = append(aiCtx.Attempts, aigw.AttemptRecord{
				Attempt:      attempt,
				Provider:     cand.Provider,
				Cluster:      cand.Cluster,
				Pool:         cand.Pool,
				Target:       cand.Target,
				CredentialID: cand.CredentialSecret,
				Latency:      latency,
				Error:        sanitizeAIError(err),
				Billable:     isTimeout || isReset,
			})
			aiCtx.Executor.RecordAttemptResult(cand.Provider, 0, err)
			if isCanceled || baseCtx.Err() != nil || i == len(aiCtx.Plan)-1 {
				break
			}
			if !aiCanFallbackOnError(aiCtx, attempt, isTimeout, isReset, !isTimeout && !isReset) {
				break
			}
			next := aiCtx.Plan[i+1]
			reason := "connect_failure"
			if isTimeout {
				reason = "timeout"
			} else if isReset {
				reason = "reset"
			}
			aiCtx.FallbackReason = reason
			aiCtx.Executor.RecordFallback(cand.Provider, next.Provider, reason)
			continue
		}

		if releaseSupply != nil {
			releaseSupply(resp.StatusCode, -1, latency, nil)
		}

		aiCtx.Attempts = append(aiCtx.Attempts, aigw.AttemptRecord{
			Attempt:      attempt,
			Provider:     cand.Provider,
			Cluster:      cand.Cluster,
			Pool:         cand.Pool,
			Target:       cand.Target,
			CredentialID: cand.CredentialSecret,
			StatusCode:   resp.StatusCode,
			Latency:      latency,
			Billable:     resp.StatusCode >= 200 && resp.StatusCode < 300,
		})
		aiCtx.Executor.RecordAttemptResult(cand.Provider, resp.StatusCode, nil)

		if cool, d, scope := aiCtx.Executor.ShouldCooldown(cand, resp.StatusCode); cool {
			aiCtx.Executor.RecordCooldown(cand, cand.UpstreamModel, scope, d)
		}

		lastResp = resp
		lastBody = body
		lastHost = host
		lastCluster = cluster
		lastLatency = latency
		lastAPIStyle = cand.APIStyle

		if i < len(aiCtx.Plan)-1 && aiCanFallbackOnStatus(aiCtx, ctx.Request.Method, resp.StatusCode) && baseCtx.Err() == nil {
			reason := fmt.Sprintf("upstream_%d", resp.StatusCode)
			aiCtx.FallbackReason = reason
			aiCtx.Executor.RecordFallback(cand.Provider, aiCtx.Plan[i+1].Provider, reason)
			if !waitRetryAfter(baseCtx, resp.Header.Get("Retry-After"), aiCtx.FallbackPolicy) {
				break
			}
			continue
		}

		aiCtx.UpstreamProtocol = codec.ParseProtocol(cand.APIStyle)
		f.setResponse(ctx, resp, body, host, cluster, attempt, latency)
		f.stats.upstreamRqTime.Observe(float64(time.Since(start).Microseconds()) / 1000.0)
		if resp.StatusCode >= 500 && ctx.StreamInfo != nil {
			f.stats.upstreamRqError.Inc()
			ctx.StreamInfo.FailureReason = fmt.Sprintf("upstream_%d", resp.StatusCode)
		}
		return
	}

	f.stats.upstreamRqTime.Observe(float64(time.Since(start).Microseconds()) / 1000.0)
	if lastResp != nil {
		if lastAPIStyle != "" {
			aiCtx.UpstreamProtocol = codec.ParseProtocol(lastAPIStyle)
		}
		f.setResponse(ctx, lastResp, lastBody, lastHost, lastCluster, attempts, lastLatency)
		if lastResp.StatusCode >= 500 || lastResp.StatusCode == 429 {
			f.stats.upstreamRqError.Inc()
			if ctx.StreamInfo != nil {
				ctx.StreamInfo.FailureReason = fmt.Sprintf("upstream_%d", lastResp.StatusCode)
			}
		}
		return
	}

	f.stats.upstreamRqError.Inc()
	if ctx.StreamInfo != nil {
		ctx.StreamInfo.Attempts = attempts
	}
	if supplyExhausted && lastErr == nil {
		hdrs := voyhttp.HeaderMap{}
		hdrs.Set("Retry-After", "1")
		ctx.SendLocalReplyWithHeaders(503, "application/json", aigw.OpenAIErrorBody("all upstream provider targets are supply-limited", "server_error", "service_overloaded"), hdrs)
		if ctx.StreamInfo != nil {
			ctx.StreamInfo.ResponseCode = 503
			ctx.StreamInfo.FailureReason = "service_overloaded"
		}
		return
	}
	code := 502
	reason := "upstream connect error"
	if errors.Is(reqCtx.Err(), context.Canceled) || errors.Is(lastErr, context.Canceled) {
		code = 499
		reason = "downstream request canceled"
	} else if errors.Is(lastErr, context.DeadlineExceeded) || errors.Is(lastErr, os.ErrDeadlineExceeded) || errors.Is(baseCtx.Err(), context.DeadlineExceeded) {
		code = 504
		reason = "upstream request timeout"
	}
	f.localReply(ctx, code, reason)
}

func (f *filter) runOneAIAttempt(
	baseCtx context.Context,
	perTry time.Duration,
	cluster *upstream.Cluster,
	cand aigw.AttemptCandidate,
	aiCtx *aigw.RequestContext,
	attempt int,
) (*upstream.Host, *nethttp.Response, []byte, time.Duration, error) {
	releaseCluster := cluster.BeginUse()
	defer releaseCluster()

	host := cluster.PickHost(&upstream.LBContext{HashKey: aiCtx.PrefixHash, Attempt: attempt})
	if host == nil {
		return nil, nil, nil, 0, fmt.Errorf("no healthy upstream in %s", cand.Cluster)
	}

	attemptCtx := baseCtx
	cancelAttempt := func() {}
	if perTry > 0 {
		attemptCtx, cancelAttempt = context.WithTimeout(baseCtx, perTry)
	}
	defer cancelAttempt()

	outreq, err := aiCtx.Executor.BuildRequest(cand, attempt, aiCtx.IdempotencyKey, host.Authority)
	if err != nil {
		return host, nil, nil, 0, err
	}

	attemptStart := time.Now()
	resp, err := host.RoundTrip(attemptCtx, outreq)
	if err != nil {
		return host, nil, nil, time.Since(attemptStart), err
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return host, resp, nil, time.Since(attemptStart), err
	}
	return host, resp, body, time.Since(attemptStart), nil
}

func (f *filter) runOneAIAttemptStream(
	baseCtx context.Context,
	perTry time.Duration,
	cluster *upstream.Cluster,
	cand aigw.AttemptCandidate,
	aiCtx *aigw.RequestContext,
	attempt int,
) (*upstream.Host, *nethttp.Response, func(), time.Duration, error) {
	releaseCluster := cluster.BeginUse()
	host := cluster.PickHost(&upstream.LBContext{HashKey: aiCtx.PrefixHash, Attempt: attempt})
	if host == nil {
		releaseCluster()
		return nil, nil, nil, 0, fmt.Errorf("no healthy upstream in %s", cand.Cluster)
	}
	outreq, err := aiCtx.Executor.BuildRequest(cand, attempt, aiCtx.IdempotencyKey, host.Authority)
	if err != nil {
		releaseCluster()
		return host, nil, nil, 0, err
	}
	attemptStart := time.Now()
	resp, err := host.RoundTripStream(baseCtx, outreq, perTry)
	if err != nil {
		releaseCluster()
		return host, nil, nil, time.Since(attemptStart), err
	}
	return host, resp, releaseCluster, time.Since(attemptStart), nil
}

type handoffReadCloser struct {
	inner     io.ReadCloser
	release   func()
	cancel    context.CancelFunc
	onClose   func()
	closeOnce sync.Once
}

func (h *handoffReadCloser) Read(p []byte) (int, error) {
	return h.inner.Read(p)
}

func (h *handoffReadCloser) Close() error {
	var err error
	h.closeOnce.Do(func() {
		err = h.inner.Close()
		if h.release != nil {
			h.release()
		}
		if h.cancel != nil {
			h.cancel()
		}
		if h.onClose != nil {
			h.onClose()
		}
	})
	return err
}

func isSSEContentType(ct string) bool {
	return strings.Contains(strings.ToLower(ct), "text/event-stream")
}

func aiCanFallbackOnError(aiCtx *aigw.RequestContext, _ int, isTimeout, isReset, isConnect bool) bool {
	fb := aiCtx.FallbackPolicy
	if fb == nil {
		return false
	}
	for _, tr := range fb.Triggers {
		switch tr {
		case aigw.TriggerTimeout:
			if isTimeout {
				return true
			}
		case aigw.TriggerReset:
			if isReset {
				return true
			}
		case aigw.TriggerConnectFailure:
			if isConnect {
				return true
			}
		}
	}
	return false
}

func aiCanFallbackOnStatus(aiCtx *aigw.RequestContext, method string, statusCode int) bool {
	fb := aiCtx.FallbackPolicy
	if fb == nil {
		return false
	}
	if isNonIdempotentMethod(method) && !aiCtx.AllowRetryPost {
		return false
	}
	for _, tr := range fb.Triggers {
		if tr == aigw.TriggerRateLimited && statusCode == 429 {
			return true
		}
		if tr == aigw.TriggerServerError {
			for _, c := range fb.RetriableStatusCodes {
				if c == statusCode {
					return true
				}
			}
		}
	}
	return false
}

func isNonIdempotentMethod(method string) bool {
	switch strings.ToUpper(method) {
	case nethttp.MethodPost, nethttp.MethodPatch:
		return true
	default:
		return false
	}
}

func waitRetryAfter(ctx context.Context, header string, fb *aigw.FallbackPolicy) bool {
	if fb == nil || !fb.RespectRetryAfter || header == "" {
		return true
	}
	secs, err := strconv.Atoi(strings.TrimSpace(header))
	if err != nil || secs <= 0 {
		return true
	}
	wait := time.Duration(secs) * time.Second
	if fb.MaxRetryAfter > 0 && wait > fb.MaxRetryAfter {
		wait = fb.MaxRetryAfter
	}
	if deadline, ok := ctx.Deadline(); ok {
		rem := time.Until(deadline)
		if rem <= 0 {
			return false
		}
		if wait > rem {
			wait = rem
		}
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func sanitizeAIError(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) {
		return "timeout"
	}
	return "upstream_error"
}

func (f *filter) setResponse(ctx *voyhttp.StreamContext, resp *nethttp.Response, body []byte, host *upstream.Host, cluster *upstream.Cluster, attempts int, connectTime time.Duration) {
	f.setResponseCommon(ctx, resp, body, nil, host, cluster, attempts, connectTime)
}

func (f *filter) setStreamResponse(ctx *voyhttp.StreamContext, resp *nethttp.Response, bodyStream io.ReadCloser, host *upstream.Host, cluster *upstream.Cluster, attempts int, connectTime time.Duration) {
	f.setResponseCommon(ctx, resp, nil, bodyStream, host, cluster, attempts, connectTime)
}

func (f *filter) setResponseCommon(ctx *voyhttp.StreamContext, resp *nethttp.Response, body []byte, bodyStream io.ReadCloser, host *upstream.Host, cluster *upstream.Cluster, attempts int, connectTime time.Duration) {
	headers := voyhttp.CloneHeader(resp.Header)
	voyhttp.RemoveHopByHop(headers)
	trailers := voyhttp.CloneHeader(resp.Trailer)

	for key, value := range f.route.ResponseHeadersToAdd {
		headers.Set(key, value)
	}
	for _, key := range f.route.ResponseHeadersToRemove {
		headers.Del(key)
	}
	headers.Set("X-Envoy-Upstream-Service-Time", strconv.FormatInt(connectTime.Milliseconds(), 10))

	ctx.Response = &voyhttp.Response{
		StatusCode: resp.StatusCode,
		Headers:    headers,
		Body:       body,
		BodyStream: bodyStream,
		Trailers:   trailers,
	}
	if ctx.StreamInfo != nil {
		ctx.StreamInfo.ResponseCode = resp.StatusCode
		ctx.StreamInfo.UpstreamCluster = cluster.Name()
		ctx.StreamInfo.UpstreamHost = host.Address
		ctx.StreamInfo.UpstreamAddress = host.Address
		ctx.StreamInfo.Attempts = attempts
		ctx.StreamInfo.UpstreamConnectTime = connectTime
	}
}

func (f *filter) localReply(ctx *voyhttp.StreamContext, code int, reason string) {
	ctx.SendLocalReply(code, reason)
	if ctx.StreamInfo != nil {
		ctx.StreamInfo.ResponseCode = code
		ctx.StreamInfo.FailureReason = reason
	}
}

type retrySet struct {
	connectFailure bool
	reset          bool
	status5xx      bool
}

func parseRetryOn(value string) retrySet {
	set := retrySet{}
	for _, token := range strings.Split(value, ",") {
		switch strings.TrimSpace(token) {
		case "connect-failure", "refused-stream":
			set.connectFailure = true
		case "reset":
			set.reset = true
		case "5xx", "retriable-status-codes":
			set.status5xx = true
		}
	}
	if value == "" {
		set.connectFailure = true
	}
	return set
}

func buildUpstreamRequest(req *voyhttp.Request, route *Route, host *upstream.Host, attempt int) (*nethttp.Request, error) {
	u, err := url.ParseRequestURI(req.Path)
	if err != nil {
		return nil, err
	}
	if u.Path == "" {
		u.Path = "/"
	}
	if route.PrefixRewrite != "" && route.match.prefix != "" && strings.HasPrefix(u.Path, route.match.prefix) {
		u.Path = route.PrefixRewrite + strings.TrimPrefix(u.Path, route.match.prefix)
	}

	headers := voyhttp.CloneHeader(req.Headers)
	voyhttp.RemoveHopByHop(headers)
	headers.Del("Content-Length")
	headers.Del("Host")

	for key, value := range route.RequestHeadersToAdd {
		headers.Set(key, value)
	}
	for _, key := range route.RequestHeadersToRemove {
		headers.Del(key)
	}

	clientIP := req.RemoteAddr
	if hostPart, _, err := net.SplitHostPort(clientIP); err == nil {
		clientIP = hostPart
	}
	if clientIP != "" {
		if prior := headers.Get("X-Forwarded-For"); prior != "" {
			headers.Set("X-Forwarded-For", prior+", "+clientIP)
		} else {
			headers.Set("X-Forwarded-For", clientIP)
		}
	}
	headers.Set("X-Forwarded-Proto", "http")
	if req.Host != "" {
		headers.Set("X-Forwarded-Host", req.Host)
	}
	headers.Set("X-Envoy-Attempt-Count", strconv.Itoa(attempt))

	hostHeader := req.Host
	if route.HostRewrite != "" {
		hostHeader = route.HostRewrite
	}
	if hostHeader == "" {
		hostHeader = host.Address
	}

	outreq := &nethttp.Request{
		Method:        req.Method,
		URL:           &url.URL{Path: u.Path, RawPath: u.RawPath, RawQuery: u.RawQuery},
		Header:        headers,
		Host:          hostHeader,
		ContentLength: int64(len(req.Body)),
		Close:         false,
	}
	if len(req.Body) > 0 {
		outreq.Body = io.NopCloser(bytes.NewReader(req.Body))
	}
	return outreq, nil
}
