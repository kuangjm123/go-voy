// Package listener implements the listener manager, listeners and network
// filter chain selection. It maps to source/common/listener_manager.
package listener

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go-voy/pkg/network"
	"go-voy/pkg/stats"
)

// FilterChainMatch specifies connection-level criteria for FilterChain selection.
type FilterChainMatch struct {
	DestinationPort      uint32
	ServerNames          []string
	TransportProtocol    string
	ApplicationProtocols []string
}

// FilterChainConfig is the runtime form of config.FilterChain.
type FilterChainConfig struct {
	Name      string
	Match     *FilterChainMatch
	Filters   []network.FilterFactory
	H2Handler func(net.Conn)
}

// ChainInfo is the connection metadata used to select a filter chain.
type ChainInfo struct {
	DestinationPort     uint32
	ServerName          string
	TransportProtocol   string
	ApplicationProtocol string
}

// FilterChain is one instantiated chain.
type FilterChain struct {
	name      string
	match     *FilterChainMatch
	filters   []network.FilterFactory
	h2Handler func(net.Conn)
}

// NewFilterManager creates the per-connection filter manager for this chain.
func (c *FilterChain) NewFilterManager(conn network.Connection) *network.FilterManager {
	return network.NewFilterManager(conn, c.filters)
}

// Name returns the chain name.
func (c *FilterChain) Name() string { return c.name }

// FilterChainManager selects a chain for a connection.
type FilterChainManager struct {
	chains       []*FilterChain
	defaultChain *FilterChain
}

// NewFilterChainManager builds the chain manager. The first chain is used as
// the default.
func NewFilterChainManager(configs []FilterChainConfig) (*FilterChainManager, error) {
	if len(configs) == 0 {
		return nil, fmt.Errorf("listener: at least one filter chain is required")
	}
	m := &FilterChainManager{}
	for _, cfg := range configs {
		chain := &FilterChain{name: cfg.Name, match: cfg.Match, filters: append([]network.FilterFactory(nil), cfg.Filters...), h2Handler: cfg.H2Handler}
		m.chains = append(m.chains, chain)
		if isEmptyMatch(cfg.Match) && m.defaultChain == nil {
			m.defaultChain = chain
		}
	}
	if m.defaultChain == nil {
		m.defaultChain = m.chains[0]
	}
	return m, nil
}

func isEmptyMatch(m *FilterChainMatch) bool {
	return m == nil || (m.DestinationPort == 0 && len(m.ServerNames) == 0 && m.TransportProtocol == "" && len(m.ApplicationProtocols) == 0)
}

func matchServerName(patterns []string, sni string) (matched bool, score int) {
	if len(patterns) == 0 {
		return true, 0
	}
	sni = strings.ToLower(strings.TrimSuffix(sni, "."))
	if sni == "" {
		return false, 0
	}
	for _, p := range patterns {
		p = strings.ToLower(strings.TrimSuffix(strings.TrimSpace(p), "."))
		if p == "" {
			continue
		}
		if p == sni {
			return true, 100
		}
		if strings.HasPrefix(p, "*.") {
			suffix := p[1:] // ".example.com"
			if strings.HasSuffix(sni, suffix) && len(sni) > len(suffix) {
				return true, 50
			}
		}
		if p == "*" {
			return true, 10
		}
	}
	return false, 0
}

// FindChain selects the most specific matching FilterChain for info (SNI, ALPN,
// destination port, and transport protocol), falling back to the default chain.
func (m *FilterChainManager) FindChain(info ChainInfo) *FilterChain {
	var (
		best      *FilterChain
		bestScore = -1
	)
	for _, c := range m.chains {
		if c.match == nil {
			if bestScore < 0 {
				best = c
				bestScore = 0
			}
			continue
		}
		if c.match.DestinationPort != 0 && info.DestinationPort != c.match.DestinationPort {
			continue
		}
		if c.match.TransportProtocol != "" && !strings.EqualFold(c.match.TransportProtocol, info.TransportProtocol) {
			continue
		}
		if len(c.match.ApplicationProtocols) > 0 {
			if info.ApplicationProtocol == "" || !slices.Contains(c.match.ApplicationProtocols, info.ApplicationProtocol) {
				continue
			}
		}
		okSNI, sniScore := matchServerName(c.match.ServerNames, info.ServerName)
		if !okSNI {
			continue
		}
		score := sniScore
		if c.match.DestinationPort != 0 {
			score += 20
		}
		if c.match.TransportProtocol != "" {
			score += 10
		}
		if len(c.match.ApplicationProtocols) > 0 {
			score += 30
		}
		if score > bestScore {
			bestScore = score
			best = c
		}
	}
	if best != nil {
		return best
	}
	return m.defaultChain
}

// Chains returns all chains (used by config dump).
func (m *FilterChainManager) Chains() []*FilterChain { return m.chains }

// ListenerConfig is the runtime listener definition.
type ListenerConfig struct {
	Name                     string
	Address                  string
	TLS                      *TLSConfig
	H2Handler                func(net.Conn)
	H2Drain                  func(context.Context) error
	H2Close                  func() error
	MaxConcurrentConnections int
	FilterChains             []FilterChainConfig
}

type listenerStats struct {
	cxTotal     *stats.Counter
	cxDestroyed *stats.Counter
	cxActive    *stats.Gauge
	cxOverflow  *stats.Counter
}

// Listener owns a bound socket and accepts connections.
type Listener struct {
	cfg       ListenerConfig
	scope     *stats.Scope
	stats     *listenerStats
	chains    atomic.Pointer[FilterChainManager]
	tlsConfig atomic.Pointer[tls.Config]

	ln      net.Listener
	connIDs network.ConnIDGenerator

	mu      sync.Mutex
	conns   map[uint64]network.Connection
	wg      sync.WaitGroup
	closing bool
}

// New binds the listener socket.
func New(cfg ListenerConfig, registry *stats.Registry) (*Listener, error) {
	chains, err := NewFilterChainManager(cfg.FilterChains)
	if err != nil {
		return nil, err
	}
	tlsCfg, err := BuildDownstreamTLSConfig(cfg.TLS)
	if err != nil {
		return nil, fmt.Errorf("listener %q: %w", cfg.Name, err)
	}
	ln, err := net.Listen("tcp", cfg.Address)
	if err != nil {
		return nil, fmt.Errorf("listener %q: listen %s: %w", cfg.Name, cfg.Address, err)
	}
	scope := registry.Scope("listener." + cfg.Name + ".")
	l := &Listener{
		cfg:   cfg,
		scope: scope,
		ln:    ln,
		conns: make(map[uint64]network.Connection),
		stats: &listenerStats{
			cxTotal:     scope.Counter("downstream_cx_total"),
			cxDestroyed: scope.Counter("downstream_cx_destroy"),
			cxActive:    scope.Gauge("downstream_cx_active"),
			cxOverflow:  scope.Counter("downstream_cx_overflow"),
		},
	}
	l.chains.Store(chains)
	if tlsCfg != nil {
		l.tlsConfig.Store(tlsCfg)
	}
	return l, nil
}

// UpdateInPlace atomically swaps the listener's FilterChainManager and TLS
// configuration without closing the bound socket or existing active connections.
func (l *Listener) UpdateInPlace(cfg ListenerConfig) error {
	chains, err := NewFilterChainManager(cfg.FilterChains)
	if err != nil {
		return err
	}
	tlsCfg, err := BuildDownstreamTLSConfig(cfg.TLS)
	if err != nil {
		return fmt.Errorf("listener %q: %w", cfg.Name, err)
	}
	l.mu.Lock()
	l.cfg.FilterChains = cfg.FilterChains
	l.cfg.TLS = cfg.TLS
	l.cfg.MaxConcurrentConnections = cfg.MaxConcurrentConnections
	l.cfg.H2Handler = cfg.H2Handler
	l.cfg.H2Drain = cfg.H2Drain
	l.cfg.H2Close = cfg.H2Close
	l.mu.Unlock()

	l.chains.Store(chains)
	l.tlsConfig.Store(tlsCfg)
	return nil
}

// Start begins accepting connections.
func (l *Listener) Start() {
	go l.acceptLoop()
}

func (l *Listener) acceptLoop() {
	for {
		conn, err := l.ln.Accept()
		if err != nil {
			return
		}
		id := l.connIDs.Next()
		networkConn := network.NewConnection(conn, id)

		l.mu.Lock()
		if l.closing {
			l.mu.Unlock()
			_ = conn.Close()
			return
		}
		if l.cfg.MaxConcurrentConnections > 0 && len(l.conns) >= l.cfg.MaxConcurrentConnections {
			l.mu.Unlock()
			l.stats.cxOverflow.Inc()
			_ = conn.Close()
			continue
		}
		l.conns[id] = networkConn
		l.wg.Add(1)
		l.mu.Unlock()

		l.stats.cxTotal.Inc()
		l.stats.cxActive.Inc()
		go l.handle(networkConn, conn)
	}
}

func (l *Listener) handle(conn network.Connection, rawConn net.Conn) {
	defer l.wg.Done()
	defer func() {
		l.mu.Lock()
		delete(l.conns, conn.ID())
		l.mu.Unlock()
		l.stats.cxActive.Dec()
		l.stats.cxDestroyed.Inc()
	}()

	chainInfo := ChainInfo{
		DestinationPort:   localPort(l.ln.Addr()),
		TransportProtocol: "raw_buffer",
	}
	var tlsConn *tls.Conn
	if tlsCfg := l.tlsConfig.Load(); tlsCfg != nil {
		tlsConn = tls.Server(rawConn, tlsCfg)
		_ = tlsConn.SetDeadline(time.Now().Add(10 * time.Second))
		if err := tlsConn.Handshake(); err != nil {
			_ = tlsConn.Close()
			return
		}
		_ = tlsConn.SetDeadline(time.Time{})
		cs := tlsConn.ConnectionState()
		chainInfo.ServerName = cs.ServerName
		chainInfo.ApplicationProtocol = cs.NegotiatedProtocol
		chainInfo.TransportProtocol = "tls"
		conn = network.NewConnection(tlsConn, conn.ID())
		l.mu.Lock()
		if _, ok := l.conns[conn.ID()]; ok {
			l.conns[conn.ID()] = conn
		}
		l.mu.Unlock()
	}

	chain := l.chains.Load().FindChain(chainInfo)
	if chain == nil {
		_ = conn.Close()
		return
	}
	if tlsConn != nil && chainInfo.ApplicationProtocol == "h2" {
		if chain.h2Handler != nil {
			chain.h2Handler(tlsConn)
			return
		}
		l.mu.Lock()
		h2Handler := l.cfg.H2Handler
		l.mu.Unlock()
		if h2Handler != nil {
			h2Handler(tlsConn)
			return
		}
	}
	chain.NewFilterManager(conn).Run()
}

func localPort(addr net.Addr) uint32 {
	if tcp, ok := addr.(*net.TCPAddr); ok {
		return uint32(tcp.Port)
	}
	return 0
}

// Drain stops accepting, waits for active connections to finish, and then
// closes whatever remains.
func (l *Listener) Drain(timeout time.Duration) {
	l.mu.Lock()
	if l.closing {
		l.mu.Unlock()
		return
	}
	l.closing = true
	h2Drain := l.cfg.H2Drain
	l.mu.Unlock()

	_ = l.ln.Close()
	if h2Drain != nil {
		go func() {
			dctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			_ = h2Drain(dctx)
		}()
	}
	done := make(chan struct{})
	go func() {
		l.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
	}
	l.closeAllConnections()
}

// Close stops the listener and closes all connections immediately.
func (l *Listener) Close() {
	l.mu.Lock()
	l.closing = true
	h2Close := l.cfg.H2Close
	l.mu.Unlock()
	_ = l.ln.Close()
	if h2Close != nil {
		_ = h2Close()
	}
	l.closeAllConnections()
}

func (l *Listener) closeAllConnections() {
	l.mu.Lock()
	conns := make([]network.Connection, 0, len(l.conns))
	for _, conn := range l.conns {
		conns = append(conns, conn)
	}
	l.mu.Unlock()
	for _, conn := range conns {
		_ = conn.Close()
	}
}

// Snapshot is the admin/debug view of a listener.
type Snapshot struct {
	Name              string `json:"name"`
	Address           string `json:"address"`
	ActiveConnections int64  `json:"active_connections"`
	Draining          bool   `json:"draining"`
}

// Snapshot returns the listener state.
func (l *Listener) Snapshot() Snapshot {
	l.mu.Lock()
	draining := l.closing
	l.mu.Unlock()
	return Snapshot{
		Name:              l.cfg.Name,
		Address:           l.cfg.Address,
		ActiveConnections: l.stats.cxActive.Value(),
		Draining:          draining,
	}
}

// Manager owns all listeners.
type Manager struct {
	mu        sync.RWMutex
	listeners map[string]*Listener
	registry  *stats.Registry
}

// NewManager creates an empty listener manager.
func NewManager(registry *stats.Registry) *Manager {
	return &Manager{listeners: make(map[string]*Listener), registry: registry}
}

// AddOrUpdate binds and starts a listener, or atomically updates its
// FilterChains and TLS configuration in place when the address is unchanged
// (preserving active connections such as long-lived SSE streams).
// When the address/port changes, it binds and starts the replacement listener
// first (Make-Before-Break) and asynchronously drains the old listener so
// port-binding errors never take down the active listener.
func (m *Manager) AddOrUpdate(cfg ListenerConfig) error {
	m.mu.RLock()
	old := m.listeners[cfg.Name]
	m.mu.RUnlock()
	if old != nil && old.cfg.Address == cfg.Address {
		return old.UpdateInPlace(cfg)
	}

	l, err := New(cfg, m.registry)
	if err != nil {
		return err
	}
	l.Start()

	m.mu.Lock()
	prev := m.listeners[cfg.Name]
	m.listeners[cfg.Name] = l
	m.mu.Unlock()

	if prev != nil {
		go prev.Drain(5 * time.Second)
	}
	return nil
}

// Remove closes and deletes a listener.
func (m *Manager) Remove(name string) {
	m.mu.Lock()
	l := m.listeners[name]
	delete(m.listeners, name)
	m.mu.Unlock()
	if l != nil {
		l.Close()
	}
}

// Get returns a listener by name.
func (m *Manager) Get(name string) *Listener {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.listeners[name]
}

// Drain drains every listener in parallel.
func (m *Manager) Drain(timeout time.Duration) {
	m.mu.RLock()
	listeners := make([]*Listener, 0, len(m.listeners))
	for _, l := range m.listeners {
		listeners = append(listeners, l)
	}
	m.mu.RUnlock()

	var wg sync.WaitGroup
	for _, l := range listeners {
		wg.Add(1)
		go func(l *Listener) {
			defer wg.Done()
			l.Drain(timeout)
		}(l)
	}
	wg.Wait()
}

// Close closes every listener.
func (m *Manager) Close() {
	m.mu.Lock()
	listeners := make([]*Listener, 0, len(m.listeners))
	for _, l := range m.listeners {
		listeners = append(listeners, l)
	}
	m.listeners = make(map[string]*Listener)
	m.mu.Unlock()
	for _, l := range listeners {
		l.Close()
	}
}

// Snapshot returns all listener states sorted by name.
func (m *Manager) Snapshot() []Snapshot {
	m.mu.RLock()
	listeners := make([]*Listener, 0, len(m.listeners))
	for _, l := range m.listeners {
		listeners = append(listeners, l)
	}
	m.mu.RUnlock()

	out := make([]Snapshot, 0, len(listeners))
	for _, l := range listeners {
		out = append(out, l.Snapshot())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}
