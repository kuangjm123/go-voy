package upstream

import (
	"bufio"
	"bytes"
	"context"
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

var errPoolClosed = errors.New("connection pool closed")

// PoolConfig controls the per-host HTTP/1.1 connection pool.
type PoolConfig struct {
	ConnectTimeout time.Duration
	IdleTimeout    time.Duration
	MaxConnections int
}

type pooledConn struct {
	conn     net.Conn
	reader   *bufio.Reader
	lastUsed time.Time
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

		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, errPoolClosed
		}

		for len(p.idle) > 0 {
			last := len(p.idle) - 1
			pc := p.idle[last]
			p.idle = p.idle[:last]
			if p.cfg.IdleTimeout > 0 && time.Since(pc.lastUsed) > p.cfg.IdleTimeout {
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
	if p.onConnect != nil {
		p.onConnect()
	}
	return &pooledConn{conn: conn, reader: bufio.NewReader(conn)}, nil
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
	// a deadline. The goroutine exits with the request.
	done := make(chan struct{})
	defer close(done)
	go func() {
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
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	resp.ContentLength = int64(len(body))
	reusable = !resp.Close
	return resp, nil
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
	Address  string
	Weight   uint32
	Metadata map[string]string

	healthy atomic.Bool
	active  atomic.Int64

	pool  *connPool
	stats *hostStats
}

func newHost(address string, weight uint32, metadata map[string]string, poolCfg PoolConfig, scope *stats.Scope) *Host {
	if weight == 0 {
		weight = 1
	}
	h := &Host{
		Address:  address,
		Weight:   weight,
		Metadata: metadata,
		pool:     newConnPool(address, poolCfg),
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
