// Package listener implements the listener manager, listeners and network
// filter chain selection. It maps to source/common/listener_manager.
package listener

import (
	"fmt"
	"net"
	"sort"
	"sync"
	"time"

	"go-voy/pkg/network"
	"go-voy/pkg/stats"
)

// FilterChainConfig is the runtime form of config.FilterChain.
type FilterChainConfig struct {
	Name    string
	Filters []network.FilterFactory
}

// ChainInfo is the connection metadata used to select a filter chain. Only
// the default chain is used today; TLS SNI and ALPN matching are extension
// points.
type ChainInfo struct {
	DestinationPort   uint32
	ServerName        string
	TransportProtocol string
}

// FilterChain is one instantiated chain.
type FilterChain struct {
	name    string
	filters []network.FilterFactory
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
		chain := &FilterChain{name: cfg.Name, filters: append([]network.FilterFactory(nil), cfg.Filters...)}
		m.chains = append(m.chains, chain)
	}
	m.defaultChain = m.chains[0]
	return m, nil
}

// FindChain returns the matching chain. Chain match conditions are not parsed
// yet, so the default chain is always selected.
func (m *FilterChainManager) FindChain(_ ChainInfo) *FilterChain {
	return m.defaultChain
}

// Chains returns all chains (used by config dump).
func (m *FilterChainManager) Chains() []*FilterChain { return m.chains }

// ListenerConfig is the runtime listener definition.
type ListenerConfig struct {
	Name         string
	Address      string
	FilterChains []FilterChainConfig
}

type listenerStats struct {
	cxTotal     *stats.Counter
	cxDestroyed *stats.Counter
	cxActive    *stats.Gauge
}

// Listener owns a bound socket and accepts connections.
type Listener struct {
	cfg    ListenerConfig
	scope  *stats.Scope
	stats  *listenerStats
	chains *FilterChainManager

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
	ln, err := net.Listen("tcp", cfg.Address)
	if err != nil {
		return nil, fmt.Errorf("listener %q: listen %s: %w", cfg.Name, cfg.Address, err)
	}
	scope := registry.Scope("listener." + cfg.Name + ".")
	return &Listener{
		cfg:    cfg,
		scope:  scope,
		chains: chains,
		ln:     ln,
		conns:  make(map[uint64]network.Connection),
		stats: &listenerStats{
			cxTotal:     scope.Counter("downstream_cx_total"),
			cxDestroyed: scope.Counter("downstream_cx_destroy"),
			cxActive:    scope.Gauge("downstream_cx_active"),
		},
	}, nil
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
		l.conns[id] = networkConn
		l.mu.Unlock()

		l.stats.cxTotal.Inc()
		l.stats.cxActive.Inc()
		l.wg.Add(1)
		go l.handle(networkConn)
	}
}

func (l *Listener) handle(conn network.Connection) {
	defer l.wg.Done()
	defer func() {
		l.mu.Lock()
		delete(l.conns, conn.ID())
		l.mu.Unlock()
		l.stats.cxActive.Dec()
		l.stats.cxDestroyed.Inc()
	}()

	chain := l.chains.FindChain(ChainInfo{DestinationPort: localPort(l.ln.Addr())})
	if chain == nil {
		_ = conn.Close()
		return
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
	l.mu.Unlock()

	_ = l.ln.Close()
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
	l.mu.Unlock()
	_ = l.ln.Close()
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

// AddOrUpdate binds and starts a listener. The old listener with the same
// name is closed first so the address can be rebound.
func (m *Manager) AddOrUpdate(cfg ListenerConfig) error {
	m.mu.RLock()
	old := m.listeners[cfg.Name]
	m.mu.RUnlock()
	if old != nil {
		old.Close()
		m.mu.Lock()
		delete(m.listeners, cfg.Name)
		m.mu.Unlock()
	}

	l, err := New(cfg, m.registry)
	if err != nil {
		return err
	}
	l.Start()

	m.mu.Lock()
	m.listeners[cfg.Name] = l
	m.mu.Unlock()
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
