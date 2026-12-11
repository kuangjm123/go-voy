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
	"time"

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

// NewFactory creates a router filter factory for a static route provider.
// defaultTimeout is used when the matched route does not configure a timeout.
func NewFactory(cm *upstream.Manager, provider *Provider, scope *stats.Scope, defaultTimeout time.Duration) voyhttp.FilterFactory {
	return NewDynamicFactory(cm, NewProviderHandle(provider), scope, defaultTimeout)
}

// NewDynamicFactory creates a router filter factory backed by an atomically
// swappable ProviderHandle. Each request captures one snapshot at DecodeHeaders
// and keeps it for the lifetime of the request.
func NewDynamicFactory(cm *upstream.Manager, handle *ProviderHandle, scope *stats.Scope, defaultTimeout time.Duration) voyhttp.FilterFactory {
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
		return &filter{cm: cm, handle: handle, defaultTimeout: defaultTimeout, stats: st}
	}
}

type filter struct {
	voyhttp.PassThroughFilter

	cm             *upstream.Manager
	handle         *ProviderHandle
	defaultTimeout time.Duration
	stats          *filterStats

	route     *Route
	forwarded bool
}

// DecodeHeaders matches a route and starts forwarding for header-only
// requests.
func (f *filter) DecodeHeaders(ctx *voyhttp.StreamContext, _ voyhttp.HeaderMap, endStream bool) voyhttp.FilterHeadersStatus {
	if f.forwarded {
		return voyhttp.StopIterationHeaders
	}
	provider := f.handle.Get()
	if provider == nil {
		f.localReply(ctx, 503, "route configuration warming")
		return voyhttp.StopIterationHeaders
	}
	f.route = provider.Match(ctx.Request)
	if f.route == nil {
		f.localReply(ctx, 404, "no route match")
		return voyhttp.StopIterationHeaders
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

	cluster := f.cm.Get(f.route.Cluster)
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
	baseCtx, cancel := context.WithTimeout(context.Background(), timeout)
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
	start := time.Now()
	f.stats.upstreamRqTotal.Inc()

	for attempt := 1; attempt <= maxRetries+1; attempt++ {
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
			if attempt <= maxRetries && retrySet.connectFailure {
				continue
			}
			break
		}

		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			lastErr = err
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
		ctx.StreamInfo.Attempts = maxRetries + 1
	}
	code := 502
	reason := "upstream connect error"
	if errors.Is(lastErr, context.DeadlineExceeded) || errors.Is(lastErr, os.ErrDeadlineExceeded) || errors.Is(baseCtx.Err(), context.DeadlineExceeded) {
		code = 504
		reason = "upstream request timeout"
	} else if lastStatus >= 500 {
		code = lastStatus
		reason = fmt.Sprintf("upstream_%d", lastStatus)
	}
	f.localReply(ctx, code, reason)
}

func (f *filter) setResponse(ctx *voyhttp.StreamContext, resp *nethttp.Response, body []byte, host *upstream.Host, cluster *upstream.Cluster, attempts int, connectTime time.Duration) {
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
