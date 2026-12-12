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

var errPoolClosed = errors.New("connection pool closed")

// TLSConfigProvider supplies the current TLS config and its rotation generation.
type TLSConfigProvider func() (*tls.Config, uint64, error)

// PoolConfig controls the per-host HTTP/1.1 connection pool.
type PoolConfig struct {
	ConnectTimeout   time.Duration
	IdleTimeout      time.Duration
	MaxConnections   int
	MaxResponseBytes int
	ServerName       string
	TLSProvider      TLSConfigProvider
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
	address string
	cfg     PoolConfig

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
	return &connPool{
		address: address,
		cfg:     cfg,
		wakeup:  make(chan struct{}),
	}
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

func (p *connPool) dial(ctx context.Context) (*pooledConn, error) {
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
	if err := req.Write(pc.conn); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	resp, err := nethttp.ReadResponse(pc.reader, req)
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
	if err := req.Write(pc.conn); err != nil {
		return fail(err)
	}
	resp, err := nethttp.ReadResponse(pc.reader, req)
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

	pool  *connPool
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
	h := &Host{
		Address:      address,
		OriginalHost: originalHost,
		Port:         port,
		Authority:    authority,
		Weight:       weight,
		Metadata:     metadata,
		pool:         newConnPool(address, poolCfg),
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

// Healthy reports the current health state.
func (h *Host) Healthy() bool { return h.healthy.Load() }

// SetHealthy updates the health state.
func (h *Host) SetHealthy(healthy bool) { h.healthy.Store(healthy) }

// ActiveRequests reports the number of in-flight requests.
func (h *Host) ActiveRequests() int64 { return h.active.Load() }

// RoundTrip sends one request to this host.
func (h *Host) RoundTrip(ctx context.Context, req *nethttp.Request) (*nethttp.Response, error) {
	h.stats.rqTotal.Inc()
	h.stats.rqActive.Inc()
	h.active.Add(1)
	start := time.Now()
	defer func() {
		h.active.Add(-1)
		h.stats.rqActive.Dec()
		h.stats.rqTime.Observe(float64(time.Since(start).Microseconds()) / 1000.0)
	}()

	resp, err := h.pool.roundTrip(ctx, req)
	if err != nil {
		h.stats.rqError.Inc()
		return nil, err
	}
	return resp, nil
}

// RoundTripStream sends one request to this host and returns the response
// with an unbuffered resp.Body stream. Active counters stay elevated until
// resp.Body.Close() completes.
func (h *Host) RoundTripStream(ctx context.Context, req *nethttp.Request, headerTimeout time.Duration) (*nethttp.Response, error) {
	h.stats.rqTotal.Inc()
	h.stats.rqActive.Inc()
	h.active.Add(1)
	start := time.Now()

	var finishOnce sync.Once
	finish := func(streamErr error) {
		finishOnce.Do(func() {
			h.active.Add(-1)
			h.stats.rqActive.Dec()
			h.stats.rqTime.Observe(float64(time.Since(start).Microseconds()) / 1000.0)
			if streamErr != nil {
				h.stats.rqError.Inc()
			}
		})
	}

	resp, err := h.pool.roundTripStream(ctx, req, headerTimeout, finish)
	if err != nil {
		finish(err)
		return nil, err
	}
	return resp, nil
}

func (h *Host) close() {
	h.pool.close()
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
