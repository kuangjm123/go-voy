// Package tcpproxy implements the TCP proxy network filter. It maps to
// source/extensions/filters/network/tcp_proxy.
package tcpproxy

import (
	"errors"
	"net"
	"sync"
	"time"

	"go-voy/pkg/buffer"
	"go-voy/pkg/config"
	"go-voy/pkg/network"
	"go-voy/pkg/stats"
	"go-voy/pkg/upstream"
)

// Config is the TCP proxy filter configuration.
type Config struct {
	StatPrefix  string          `yaml:"stat_prefix"`
	Cluster     string          `yaml:"cluster"`
	IdleTimeout config.Duration `yaml:"idle_timeout"`
}

var (
	errNoCluster = errors.New("tcp_proxy: cluster not found")
	errNoHost    = errors.New("tcp_proxy: no healthy host")
)

type proxyStats struct {
	downstreamCx   *stats.Counter
	upstreamCx     *stats.Counter
	upstreamCxFail *stats.Counter
	rxBytes        *stats.Counter
	txBytes        *stats.Counter
}

// New creates a network filter factory.
func New(cfg Config, cm *upstream.Manager, registry *stats.Registry) network.FilterFactory {
	if cfg.StatPrefix == "" {
		cfg.StatPrefix = "tcp_proxy"
	}
	scope := registry.Scope("tcp." + cfg.StatPrefix + ".")
	st := &proxyStats{
		downstreamCx:   scope.Counter("downstream_cx_total"),
		upstreamCx:     scope.Counter("upstream_cx_total"),
		upstreamCxFail: scope.Counter("upstream_cx_connect_fail"),
		rxBytes:        scope.Counter("downstream_cx_rx_bytes_total"),
		txBytes:        scope.Counter("downstream_cx_tx_bytes_total"),
	}
	return func(callbacks network.FilterCallbacks) network.Filter {
		return &filter{cfg: cfg, cm: cm, callbacks: callbacks, stats: st}
	}
}

type filter struct {
	network.PassThroughFilter

	cfg       Config
	cm        *upstream.Manager
	callbacks network.FilterCallbacks
	stats     *proxyStats

	mu     sync.Mutex
	conn   net.Conn
	closed bool
}

// OnNewConnection implements network.ReadFilter. The upstream connection is
// established lazily on the first byte, mirroring the useful behavior without
// adding a pending-connection state machine yet.
func (f *filter) OnNewConnection() network.FilterStatus {
	f.stats.downstreamCx.Inc()
	return network.Continue
}

// OnData implements network.ReadFilter.
func (f *filter) OnData(data *buffer.Buffer, endStream bool) network.FilterStatus {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return network.StopIteration
	}
	conn := f.conn
	f.mu.Unlock()

	if conn == nil {
		var err error
		conn, err = f.connect()
		if err != nil {
			f.stats.upstreamCxFail.Inc()
			f.close()
			return network.StopIteration
		}
		f.mu.Lock()
		if f.closed {
			f.mu.Unlock()
			_ = conn.Close()
			return network.StopIteration
		}
		f.conn = conn
		f.mu.Unlock()
		go f.readLoop(conn)
	}

	f.touch(conn)
	if _, err := conn.Write(data.Bytes()); err != nil {
		f.close()
		return network.StopIteration
	}
	f.stats.rxBytes.Add(uint64(data.Len()))

	if endStream {
		if tcp, ok := conn.(*net.TCPConn); ok {
			_ = tcp.CloseWrite()
		}
	}
	return network.StopIteration
}

func (f *filter) connect() (net.Conn, error) {
	cluster := f.cm.Get(f.cfg.Cluster)
	if cluster == nil {
		return nil, errNoCluster
	}
	host := cluster.PickHost(&upstream.LBContext{})
	if host == nil {
		return nil, errNoHost
	}
	timeout := cluster.ConnectTimeout()
	if timeout <= 0 {
		timeout = time.Second
	}
	conn, err := net.DialTimeout("tcp", host.Address, timeout)
	if err != nil {
		return nil, err
	}
	f.stats.upstreamCx.Inc()
	return conn, nil
}

func (f *filter) readLoop(conn net.Conn) {
	buf := make([]byte, 32*1024)
	for {
		f.touch(conn)
		n, err := conn.Read(buf)
		if n > 0 {
			if writeErr := f.callbacks.Write(buf[:n]); writeErr != nil {
				f.close()
				return
			}
			f.stats.txBytes.Add(uint64(n))
		}
		if err != nil {
			f.close()
			return
		}
	}
}

// OnDestroy implements network.Filter. It must not call back into the filter
// manager: the manager is already closing and owns the downstream socket.
func (f *filter) OnDestroy() {
	f.shutdown()
}

func (f *filter) touch(conn net.Conn) {
	if idle := f.cfg.IdleTimeout.Std(); idle > 0 {
		_ = conn.SetDeadline(time.Now().Add(idle))
	}
}

func (f *filter) close() {
	f.shutdown()
	_ = f.callbacks.Close()
}

// shutdown closes the upstream connection exactly once. It is safe to call
// from the data path, the upstream read loop and OnDestroy.
func (f *filter) shutdown() {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return
	}
	f.closed = true
	conn := f.conn
	f.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
}
