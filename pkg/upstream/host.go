package upstream

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	nethttp "net/http"
	"sync"
	"sync/atomic"
	"time"

	"go-voy/pkg/stats"
)

const defaultMaxResponseBytes = 16 * 1024 * 1024

var (
	errPoolClosed = errors.New("connection pool closed")
	// ErrCircuitBreakerOpen is returned immediately when host/cluster active
	// requests exceed the configured circuit-breaker threshold.
	ErrCircuitBreakerOpen = errors.New("upstream circuit breaker overflow")
)

// TLSConfigProvider supplies the current TLS config and its rotation generation.
type TLSConfigProvider func() (*tls.Config, uint64, error)

// PoolConfig controls the per-host connection pool, optional HTTP/2 transport,
// and circuit-breaker / passive outlier thresholds.
type PoolConfig struct {
	ConnectTimeout        time.Duration
	IdleTimeout           time.Duration
	MaxConnections        int
	MaxRequests           int // 0 = unlimited; >0 fast-fails with ErrCircuitBreakerOpen
	MaxResponseBytes      int
	ServerName            string
	BlockPrivateIPs       bool
	EnableHTTP2           bool          // when true, uses stdlib http.Transport with ForceAttemptHTTP2
	OutlierConsecutive5xx int           // >0 enables passive outlier ejection after N consecutive errors
	OutlierBaseEjectTime  time.Duration // default 15s
	TLSProvider           TLSConfigProvider
}

type pooledConn struct {
	conn     net.Conn
	reader   *bufio.Reader
	lastUsed time.Time
	tlsGen   uint64
}

// connPool is a bounded HTTP/1.1 pool. One request owns a connection at a
// time; HTTP/2 multiplexing is a later phase.
type connPool struct {
	address         string
	cfg             PoolConfig
	blockPrivateIPs atomic.Bool

	mu     sync.Mutex
	idle   []*pooledConn
	open   int
	wakeup chan struct{}
	closed bool

	onConnect      func()
	onConnectError func()

	closeOnce sync.Once
}

func newConnPool(address string, cfg PoolConfig) *connPool {
	if cfg.MaxConnections <= 0 {
		cfg.MaxConnections = 1024
	}
	p := &connPool{
		address: address,
		cfg:     cfg,
		wakeup:  make(chan struct{}),
	}
	p.blockPrivateIPs.Store(cfg.BlockPrivateIPs)
	return p
}

func (p *connPool) setBlockPrivateIPs(block bool) {
	p.blockPrivateIPs.Store(block)
	p.mu.Lock()
	p.cfg.BlockPrivateIPs = block
	p.mu.Unlock()
}

func (p *connPool) broadcastLocked() {
	close(p.wakeup)
	p.wakeup = make(chan struct{})
}

func (p *connPool) acquire(ctx context.Context) (*pooledConn, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		var curTLSGen uint64
		if p.cfg.TLSProvider != nil {
			if _, gen, err := p.cfg.TLSProvider(); err == nil {
				curTLSGen = gen
			}
		}

		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, errPoolClosed
		}

		for len(p.idle) > 0 {
			last := len(p.idle) - 1
			pc := p.idle[last]
			p.idle = p.idle[:last]
			expired := p.cfg.IdleTimeout > 0 && time.Since(pc.lastUsed) > p.cfg.IdleTimeout
			staleTLS := p.cfg.TLSProvider != nil && pc.tlsGen != curTLSGen
			if expired || staleTLS {
				p.open--
				p.broadcastLocked()
				p.mu.Unlock()
				_ = pc.conn.Close()
				p.mu.Lock()
				if p.closed {
					p.mu.Unlock()
					return nil, errPoolClosed
				}
				continue
			}
			p.mu.Unlock()
			return pc, nil
		}

		if p.open < p.cfg.MaxConnections {
			p.open++
			p.mu.Unlock()
			pc, err := p.dial(ctx)
			if err != nil {
				p.mu.Lock()
				p.open--
				p.broadcastLocked()
				p.mu.Unlock()
				return nil, err
			}
			return pc, nil
		}

		waitCh := p.wakeup
		p.mu.Unlock()
		select {
		case <-waitCh:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func isBlockedPrivateIP(ip net.IP) bool {
	if ip == nil {
		return false
	}
	return ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() || ip.IsUnspecified() || ip.IsMulticast()
}

func (p *connPool) dial(ctx context.Context) (*pooledConn, error) {
	blockPriv := p.blockPrivateIPs.Load()
	if blockPriv {
		if h, _, err := net.SplitHostPort(p.address); err == nil {
			if ip := net.ParseIP(h); isBlockedPrivateIP(ip) {
				return nil, fmt.Errorf("dial %s: blocked private/metadata IP by SSRF policy", p.address)
			}
		}
	}
	timeout := p.cfg.ConnectTimeout
	if deadline, ok := ctx.Deadline(); ok {
		if remaining := time.Until(deadline); remaining < timeout {
			timeout = remaining
		}
	}
	dialer := net.Dialer{Timeout: timeout}
	conn, err := dialer.DialContext(ctx, "tcp", p.address)
	if err != nil {
		if p.onConnectError != nil {
			p.onConnectError()
		}
		return nil, fmt.Errorf("dial %s: %w", p.address, err)
	}
	if blockPriv {
		if tcpAddr, ok := conn.RemoteAddr().(*net.TCPAddr); ok && isBlockedPrivateIP(tcpAddr.IP) {
			_ = conn.Close()
			return nil, fmt.Errorf("dial %s: resolved IP %s blocked by SSRF policy", p.address, tcpAddr.IP)
		}
	}

	var tlsGen uint64
	if p.cfg.TLSProvider != nil {
		tlsCfg, gen, err := p.cfg.TLSProvider()
		if err != nil {
			_ = conn.Close()
			if p.onConnectError != nil {
				p.onConnectError()
			}
			return nil, fmt.Errorf("tls config %s: %w", p.address, err)
		}
		cloned := tlsCfg.Clone()
		if cloned.MinVersion == 0 {
			cloned.MinVersion = tls.VersionTLS12
		}
		if cloned.ServerName == "" {
			cloned.ServerName = p.cfg.ServerName
		}
		tlsConn := tls.Client(conn, cloned)
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			_ = conn.Close()
			if p.onConnectError != nil {
				p.onConnectError()
			}
			return nil, fmt.Errorf("tls handshake %s: %w", p.address, err)
		}
		conn = tlsConn
		tlsGen = gen
	}

	if p.onConnect != nil {
		p.onConnect()
	}
	return &pooledConn{conn: conn, reader: bufio.NewReader(conn), tlsGen: tlsGen}, nil
}

func (p *connPool) release(pc *pooledConn, reusable bool) {
	if pc == nil {
		return
	}
	p.mu.Lock()
	if !reusable || p.closed || len(p.idle) >= p.cfg.MaxConnections {
		p.open--
		p.broadcastLocked()
		p.mu.Unlock()
		_ = pc.conn.Close()
		return
	}
	pc.lastUsed = time.Now()
	p.idle = append(p.idle, pc)
	p.broadcastLocked()
	p.mu.Unlock()
}

// roundTrip performs exactly one HTTP/1.1 exchange. The response body is
// buffered so the connection can be returned to the pool deterministically.
func (p *connPool) roundTrip(ctx context.Context, req *nethttp.Request) (*nethttp.Response, error) {
	pc, err := p.acquire(ctx)
	if err != nil {
		return nil, err
	}
	reusable := false
	defer func() { p.release(pc, reusable) }()

	if deadline, ok := ctx.Deadline(); ok {
		_ = pc.conn.SetDeadline(deadline)
		defer pc.conn.SetDeadline(time.Time{})
	}

	// Unblock a blocked write/read if the request context is canceled without
	// a deadline. Wait for the watcher goroutine to exit before releasing pc.
	done := make(chan struct{})
	watcherDone := make(chan struct{})
	defer func() {
		close(done)
		<-watcherDone
	}()
	go func() {
		defer close(watcherDone)
		select {
		case <-ctx.Done():
			_ = pc.conn.SetDeadline(time.Now())
		case <-done:
		}
	}()

	req.Close = false
	req.Header.Del("Expect")
	if err := req.Write(pc.conn); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	resp, err := readFinalHTTPResponse(pc.reader, req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	maxResp := p.cfg.MaxResponseBytes
	if maxResp <= 0 {
		maxResp = defaultMaxResponseBytes
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, int64(maxResp)+1))
	_ = resp.Body.Close()
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	if len(body) > maxResp {
		return nil, fmt.Errorf("upstream response exceeds max_response_bytes (%d)", maxResp)
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	resp.ContentLength = int64(len(body))
	reusable = !resp.Close
	return resp, nil
}

// roundTripStream sends one HTTP/1.1 request and returns the response with a
// live streaming Body. The caller must close resp.Body to return or close the
// underlying pooled connection and invoke onFinish.
func (p *connPool) roundTripStream(ctx context.Context, req *nethttp.Request, headerTimeout time.Duration, onFinish func(error)) (*nethttp.Response, error) {
	pc, err := p.acquire(ctx)
	if err != nil {
		return nil, err
	}

	var hdrDeadline time.Time
	if headerTimeout > 0 {
		hdrDeadline = time.Now().Add(headerTimeout)
	}
	if ctxDeadline, ok := ctx.Deadline(); ok {
		if hdrDeadline.IsZero() || ctxDeadline.Before(hdrDeadline) {
			hdrDeadline = ctxDeadline
		}
	}
	if !hdrDeadline.IsZero() {
		_ = pc.conn.SetDeadline(hdrDeadline)
	}

	done := make(chan struct{})
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		select {
		case <-ctx.Done():
			_ = pc.conn.SetDeadline(time.Now())
		case <-done:
		}
	}()

	fail := func(err error) (*nethttp.Response, error) {
		close(done)
		<-watcherDone
		p.release(pc, false)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}

	req.Close = false
	req.Header.Del("Expect")
	if err := req.Write(pc.conn); err != nil {
		return fail(err)
	}
	resp, err := readFinalHTTPResponse(pc.reader, req)
	if err != nil {
		return fail(err)
	}

	if ctx.Err() == nil {
		if ctxDeadline, ok := ctx.Deadline(); ok {
			_ = pc.conn.SetDeadline(ctxDeadline)
		} else {
			_ = pc.conn.SetDeadline(time.Time{})
		}
	}

	resp.Body = &streamBody{
		inner:       resp.Body,
		pool:        p,
		pc:          pc,
		ctx:         ctx,
		respClose:   resp.Close,
		done:        done,
		watcherDone: watcherDone,
		onFinish:    onFinish,
	}
	return resp, nil
}

// readFinalHTTPResponse skips any 1xx interim responses (e.g. 100 Continue,
// 102 Processing, 103 Early Hints) and returns the final HTTP response.
func readFinalHTTPResponse(r *bufio.Reader, req *nethttp.Request) (*nethttp.Response, error) {
	for i := 0; i < 8; i++ {
		resp, err := nethttp.ReadResponse(r, req)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode >= 100 && resp.StatusCode < 200 && resp.StatusCode != nethttp.StatusSwitchingProtocols {
			if resp.Body != nil {
				_ = resp.Body.Close()
			}
			continue
		}
		return resp, nil
	}
	return nil, errors.New("too many 1xx interim upstream responses")
}

type streamBody struct {
	inner       io.ReadCloser
	pool        *connPool
	pc          *pooledConn
	ctx         context.Context
	respClose   bool
	done        chan struct{}
	watcherDone chan struct{}
	onFinish    func(error)

	mu        sync.Mutex
	eofClean  bool
	streamErr error
	closeOnce sync.Once
}

func (b *streamBody) Read(p []byte) (int, error) {
	n, err := b.inner.Read(p)
	if err == io.EOF {
		b.mu.Lock()
		b.eofClean = true
		b.mu.Unlock()
		return n, io.EOF
	}
	if err != nil {
		if b.ctx.Err() != nil {
			err = b.ctx.Err()
		}
		b.mu.Lock()
		if b.streamErr == nil {
			b.streamErr = err
		}
		b.mu.Unlock()
	}
	return n, err
}

func (b *streamBody) Close() error {
	var closeErr error
	b.closeOnce.Do(func() {
		close(b.done)
		<-b.watcherDone
		closeErr = b.inner.Close()

		b.mu.Lock()
		eofClean := b.eofClean
		streamErr := b.streamErr
		b.mu.Unlock()

		reusable := eofClean && !b.respClose && b.ctx.Err() == nil && closeErr == nil
		if reusable {
			_ = b.pc.conn.SetDeadline(time.Time{})
		}
		b.pool.release(b.pc, reusable)
		if b.onFinish != nil {
			b.onFinish(streamErr)
		}
	})
	return closeErr
}

func (p *connPool) close() {
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		idle := p.idle
		p.idle = nil
		p.open -= len(idle)
		p.broadcastLocked()
		p.mu.Unlock()

		for _, pc := range idle {
			_ = pc.conn.Close()
		}
	})
}

// hostStats is the per endpoint metric set.
type hostStats struct {
	cxTotal       *stats.Counter
	cxConnectFail *stats.Counter
	rqTotal       *stats.Counter
	rqError       *stats.Counter
	rqActive      *stats.Gauge
	rqTime        *stats.Histogram
}

// Host is one upstream endpoint.
type Host struct {
	Address      string
	OriginalHost string
	Port         uint32
	Authority    string
	Weight       uint32
	Metadata     map[string]string

	healthy atomic.Bool
	active  atomic.Int64

	// Inference-aware GPU telemetry (M10.4: vLLM / SGLang queue depth & KV-cache usage)
	queueDepth      atomic.Int64
	kvCacheUsagePct atomic.Int64

	// Passive outlier detection state
	consecutiveErrors atomic.Int64
	ejectedUntilUnix  atomic.Int64 // UnixNano; 0 = not ejected
	outlierThreshold  int
	outlierBaseEject  time.Duration
	maxRequests       int

	pool *connPool

	// Optional stdlib HTTP/2-capable transport (used when PoolConfig.EnableHTTP2 is set).
	h2Mu        sync.Mutex
	h2Transport *nethttp.Transport
	h2TLSGen    uint64
	h2Enabled   bool

	stats *hostStats
}

func newHost(address, originalHost string, port uint32, weight uint32, metadata map[string]string, poolCfg PoolConfig, scope *stats.Scope) *Host {
	if weight == 0 {
		weight = 1
	}
	if originalHost == "" {
		originalHost = address
	}
	authority := originalHost
	if port > 0 && port != 80 && port != 443 {
		authority = net.JoinHostPort(originalHost, fmt.Sprintf("%d", port))
	}
	if poolCfg.ServerName == "" {
		poolCfg.ServerName = originalHost
	}
	baseEject := poolCfg.OutlierBaseEjectTime
	if baseEject <= 0 {
		baseEject = 15 * time.Second
	}
	h := &Host{
		Address:          address,
		OriginalHost:     originalHost,
		Port:             port,
		Authority:        authority,
		Weight:           weight,
		Metadata:         metadata,
		outlierThreshold: poolCfg.OutlierConsecutive5xx,
		outlierBaseEject: baseEject,
		maxRequests:      poolCfg.MaxRequests,
		h2Enabled:        poolCfg.EnableHTTP2,
		pool:             newConnPool(address, poolCfg),
		stats: &hostStats{
			cxTotal:       scope.Counter("upstream_cx_total"),
			cxConnectFail: scope.Counter("upstream_cx_connect_fail"),
			rqTotal:       scope.Counter("upstream_rq_total"),
			rqError:       scope.Counter("upstream_rq_error"),
			rqActive:      scope.Gauge("upstream_rq_active"),
			rqTime:        scope.Histogram("upstream_rq_time"),
		},
	}
	// A static endpoint starts healthy. Active health checking may later flip
	// the state; see pkg/upstream/health_check.go.
	h.healthy.Store(true)
	h.pool.onConnect = h.stats.cxTotal.Inc
	h.pool.onConnectError = h.stats.cxConnectFail.Inc
	return h
}

// Healthy reports the current active health state.
func (h *Host) Healthy() bool { return h.healthy.Load() }

// SetHealthy updates the active health state.
func (h *Host) SetHealthy(healthy bool) { h.healthy.Store(healthy) }

// QueueDepth returns the last reported inference waiting queue depth (e.g. vLLM).
func (h *Host) QueueDepth() int64 { return h.queueDepth.Load() }

// SetQueueDepth updates the host's observed inference queue depth.
func (h *Host) SetQueueDepth(n int64) {
	if n < 0 {
		n = 0
	}
	h.queueDepth.Store(n)
}

// KVCacheUsagePct returns the last reported GPU KV-cache utilization percentage (0..100).
func (h *Host) KVCacheUsagePct() int64 { return h.kvCacheUsagePct.Load() }

// SetKVCacheUsagePct updates the host's observed GPU KV-cache utilization percentage (0..100).
func (h *Host) SetKVCacheUsagePct(pct int64) {
	if pct < 0 {
		pct = 0
	} else if pct > 100 {
		pct = 100
	}
	h.kvCacheUsagePct.Store(pct)
}

// EffectiveLoad combines local in-flight requests and reported inference queue depth.
func (h *Host) EffectiveLoad() int64 {
	return h.active.Load() + h.queueDepth.Load()
}

// IsEjected reports whether passive outlier detection currently has this host ejected.
func (h *Host) IsEjected(now time.Time) bool {
	until := h.ejectedUntilUnix.Load()
	return until > 0 && now.UnixNano() < until
}

func (h *Host) recordOutcome(statusCode int, err error) {
	if h.outlierThreshold <= 0 {
		return
	}
	if err != nil || statusCode >= 500 {
		n := h.consecutiveErrors.Add(1)
		if int(n) >= h.outlierThreshold {
			h.ejectedUntilUnix.Store(time.Now().Add(h.outlierBaseEject).UnixNano())
			h.consecutiveErrors.Store(0)
		}
		return
	}
	h.consecutiveErrors.Store(0)
}

func (h *Host) acquireCircuitBreaker() bool {
	if h.maxRequests <= 0 {
		return true
	}
	for {
		cur := h.active.Load()
		if int(cur) >= h.maxRequests {
			return false
		}
		if h.active.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

func (h *Host) getH2Transport() (*nethttp.Transport, error) {
	h.pool.mu.Lock()
	cfg := h.pool.cfg
	h.pool.mu.Unlock()

	var tlsCfg *tls.Config
	var gen uint64
	if cfg.TLSProvider != nil {
		raw, g, err := cfg.TLSProvider()
		if err != nil {
			return nil, err
		}
		cloned := raw.Clone()
		if cloned.MinVersion == 0 {
			cloned.MinVersion = tls.VersionTLS12
		}
		if cloned.ServerName == "" {
			cloned.ServerName = cfg.ServerName
		}
		tlsCfg = cloned
		gen = g
	}

	h.h2Mu.Lock()
	defer h.h2Mu.Unlock()
	if h.h2Transport != nil && h.h2TLSGen == gen {
		return h.h2Transport, nil
	}
	if h.h2Transport != nil {
		h.h2Transport.CloseIdleConnections()
	}
	dialAddr := h.Address
	blockPrivate := cfg.BlockPrivateIPs
	timeout := cfg.ConnectTimeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	tr := &nethttp.Transport{
		ForceAttemptHTTP2:   true,
		MaxIdleConns:        cfg.MaxConnections,
		MaxIdleConnsPerHost: cfg.MaxConnections,
		MaxConnsPerHost:     cfg.MaxConnections,
		IdleConnTimeout:     cfg.IdleTimeout,
		TLSClientConfig:     tlsCfg,
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			if blockPrivate {
				if hostPart, _, err := net.SplitHostPort(dialAddr); err == nil {
					if ip := net.ParseIP(hostPart); isBlockedPrivateIP(ip) {
						return nil, fmt.Errorf("dial %s: blocked private/metadata IP by SSRF policy", dialAddr)
					}
				}
			}
			conn, err := (&net.Dialer{Timeout: timeout}).DialContext(ctx, network, dialAddr)
			if err != nil {
				h.stats.cxConnectFail.Inc()
				return nil, err
			}
			if blockPrivate {
				if tcpAddr, ok := conn.RemoteAddr().(*net.TCPAddr); ok && isBlockedPrivateIP(tcpAddr.IP) {
					_ = conn.Close()
					return nil, fmt.Errorf("dial %s: resolved IP %s blocked by SSRF policy", dialAddr, tcpAddr.IP)
				}
			}
			h.stats.cxTotal.Inc()
			return conn, nil
		},
	}
	h.h2Transport = tr
	h.h2TLSGen = gen
	return tr, nil
}

// ActiveRequests reports the number of in-flight requests.
func (h *Host) ActiveRequests() int64 { return h.active.Load() }

// RoundTrip sends one request to this host.
func (h *Host) RoundTrip(ctx context.Context, req *nethttp.Request) (*nethttp.Response, error) {
	if !h.acquireCircuitBreaker() {
		h.stats.rqError.Inc()
		return nil, ErrCircuitBreakerOpen
	}
	if h.maxRequests <= 0 {
		h.active.Add(1)
	}
	h.stats.rqTotal.Inc()
	h.stats.rqActive.Inc()
	start := time.Now()
	defer func() {
		h.active.Add(-1)
		h.stats.rqActive.Dec()
		h.stats.rqTime.Observe(float64(time.Since(start).Microseconds()) / 1000.0)
	}()

	var (
		resp *nethttp.Response
		err  error
	)
	if h.h2Enabled {
		var tr *nethttp.Transport
		tr, err = h.getH2Transport()
		if err == nil {
			outReq := req.Clone(ctx)
			if outReq.URL.Scheme == "" {
				if h.pool.cfg.TLSProvider != nil {
					outReq.URL.Scheme = "https"
				} else {
					outReq.URL.Scheme = "http"
				}
			}
			if outReq.URL.Host == "" {
				outReq.URL.Host = h.Authority
			}
			resp, err = tr.RoundTrip(outReq)
			if err == nil {
				maxResp := h.pool.cfg.MaxResponseBytes
				if maxResp <= 0 {
					maxResp = defaultMaxResponseBytes
				}
				body, rErr := io.ReadAll(io.LimitReader(resp.Body, int64(maxResp)+1))
				_ = resp.Body.Close()
				if rErr != nil {
					err = rErr
				} else if len(body) > maxResp {
					err = fmt.Errorf("upstream response exceeds max_response_bytes (%d)", maxResp)
				} else {
					resp.Body = io.NopCloser(bytes.NewReader(body))
					resp.ContentLength = int64(len(body))
				}
			}
		}
	} else {
		resp, err = h.pool.roundTrip(ctx, req)
	}
	if err != nil {
		h.stats.rqError.Inc()
		h.recordOutcome(0, err)
		return nil, err
	}
	h.recordOutcome(resp.StatusCode, nil)
	return resp, nil
}

// RoundTripStream sends one request to this host and returns the response
// with an unbuffered resp.Body stream. Active counters stay elevated until
// resp.Body.Close() completes.
func (h *Host) RoundTripStream(ctx context.Context, req *nethttp.Request, headerTimeout time.Duration) (*nethttp.Response, error) {
	if !h.acquireCircuitBreaker() {
		h.stats.rqError.Inc()
		return nil, ErrCircuitBreakerOpen
	}
	if h.maxRequests <= 0 {
		h.active.Add(1)
	}
	h.stats.rqTotal.Inc()
	h.stats.rqActive.Inc()
	start := time.Now()

	var finishOnce sync.Once
	finish := func(streamErr error) {
		finishOnce.Do(func() {
			h.active.Add(-1)
			h.stats.rqActive.Dec()
			h.stats.rqTime.Observe(float64(time.Since(start).Microseconds()) / 1000.0)
			if streamErr != nil {
				h.stats.rqError.Inc()
				h.recordOutcome(0, streamErr)
			}
		})
	}

	if h.h2Enabled {
		tr, err := h.getH2Transport()
		if err != nil {
			finish(err)
			return nil, err
		}
		outReq := req.Clone(ctx)
		if outReq.URL.Scheme == "" {
			if h.pool.cfg.TLSProvider != nil {
				outReq.URL.Scheme = "https"
			} else {
				outReq.URL.Scheme = "http"
			}
		}
		if outReq.URL.Host == "" {
			outReq.URL.Host = h.Authority
		}
		resp, err := tr.RoundTrip(outReq)
		if err != nil {
			finish(err)
			return nil, err
		}
		h.recordOutcome(resp.StatusCode, nil)
		origBody := resp.Body
		resp.Body = &h2StreamBody{ReadCloser: origBody, onClose: finish}
		return resp, nil
	}

	resp, err := h.pool.roundTripStream(ctx, req, headerTimeout, finish)
	if err != nil {
		finish(err)
		return nil, err
	}
	h.recordOutcome(resp.StatusCode, nil)
	return resp, nil
}

type h2StreamBody struct {
	io.ReadCloser
	onClose   func(error)
	once      sync.Once
	mu        sync.Mutex
	streamErr error
}

func (b *h2StreamBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		b.mu.Lock()
		if b.streamErr == nil {
			b.streamErr = err
		}
		b.mu.Unlock()
	}
	return n, err
}

func (b *h2StreamBody) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(func() {
		if b.onClose != nil {
			b.mu.Lock()
			se := b.streamErr
			b.mu.Unlock()
			b.onClose(se)
		}
	})
	return err
}

func (h *Host) close() {
	h.pool.close()
	h.h2Mu.Lock()
	if h.h2Transport != nil {
		h.h2Transport.CloseIdleConnections()
		h.h2Transport = nil
	}
	h.h2Mu.Unlock()
	h.stats.rqActive.Set(0)
}

// HostSnapshot is the admin/debug view of one host.
type HostSnapshot struct {
	Address        string            `json:"address"`
	Healthy        bool              `json:"healthy"`
	Weight         uint32            `json:"weight"`
	Metadata       map[string]string `json:"metadata,omitempty"`
	ActiveRequests int64             `json:"active_requests"`
}
