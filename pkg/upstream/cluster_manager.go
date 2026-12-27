package upstream

import (
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"go-voy/pkg/config"
	"go-voy/pkg/secret"
	"go-voy/pkg/stats"
)

const (
	defaultRetireGrace   = 2 * time.Second
	defaultRetireMaxWait = 30 * time.Second
	retirePollInterval   = 20 * time.Millisecond
)

// Manager owns all clusters. The router asks it for a cluster by name, and the
// admin server asks it for a snapshot. It maps to Upstream::ClusterManagerImpl.
type Manager struct {
	mu              sync.RWMutex
	clusters        map[string]*Cluster
	static          map[string]struct{}
	retiring        map[*Cluster]struct{}
	scope           *stats.Scope
	secrets         *secret.Store
	blockPrivateIPs bool

	retireGrace   time.Duration
	retireMaxWait time.Duration

	done      chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
}

// NewManager creates an empty cluster manager with default retiring timings.
func NewManager(root *stats.Scope) *Manager {
	return &Manager{
		clusters:      make(map[string]*Cluster),
		static:        make(map[string]struct{}),
		retiring:      make(map[*Cluster]struct{}),
		scope:         root,
		retireGrace:   defaultRetireGrace,
		retireMaxWait: defaultRetireMaxWait,
		done:          make(chan struct{}),
	}
}

// SetSecretStore attaches the shared SDS secret store used for upstream TLS.
func (m *Manager) SetSecretStore(s *secret.Store) {
	m.mu.Lock()
	m.secrets = s
	m.mu.Unlock()
}

// SetBlockPrivateIPs enables dial-time SSRF blocking of private/metadata IPs
// across dynamically resolved upstream connections.
func (m *Manager) SetBlockPrivateIPs(block bool) {
	m.mu.Lock()
	m.blockPrivateIPs = block
	clusters := make([]*Cluster, 0, len(m.clusters))
	for _, c := range m.clusters {
		clusters = append(clusters, c)
	}
	m.mu.Unlock()
	for _, c := range clusters {
		c.SetBlockPrivateIPs(block)
	}
}

func (m *Manager) secretStore() *secret.Store {
	m.mu.RLock()
	s := m.secrets
	m.mu.RUnlock()
	return s
}

func (m *Manager) isBlockPrivateIPs() bool {
	m.mu.RLock()
	b := m.blockPrivateIPs
	m.mu.RUnlock()
	return b
}

// SetRetireTiming overrides the grace period and max drain wait for retiring
// replaced or removed clusters. Intended for tests.
func (m *Manager) SetRetireTiming(grace, maxWait time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.retireGrace = grace
	m.retireMaxWait = maxWait
}

// AddStatic creates a static cluster and records static ownership so later
// dynamic CDS full-set updates cannot delete or overwrite it.
func (m *Manager) AddStatic(cfg config.Cluster) error {
	m.mu.Lock()
	if _, exists := m.clusters[cfg.Name]; exists {
		m.mu.Unlock()
		return fmt.Errorf("cluster %q already exists", cfg.Name)
	}
	m.mu.Unlock()

	cluster, err := NewClusterWithSecrets(cfg, m.scope, m.secretStore())
	if err != nil {
		return err
	}
	if m.isBlockPrivateIPs() {
		cluster.SetBlockPrivateIPs(true)
	}

	m.mu.Lock()
	m.clusters[cfg.Name] = cluster
	m.static[cfg.Name] = struct{}{}
	m.mu.Unlock()
	return nil
}

// AddOrUpdate creates a cluster and atomically swaps it in. Any replaced
// cluster enters retiring and is closed after its grace period and in-flight
// requests complete.
func (m *Manager) AddOrUpdate(cfg config.Cluster) error {
	cluster, err := NewClusterWithSecrets(cfg, m.scope, m.secretStore())
	if err != nil {
		return err
	}
	if m.isBlockPrivateIPs() {
		cluster.SetBlockPrivateIPs(true)
	}
	m.mu.Lock()
	old := m.clusters[cfg.Name]
	m.clusters[cfg.Name] = cluster
	m.mu.Unlock()
	if old != nil {
		m.retire(old)
	}
	return nil
}

// SyncDynamic atomically applies an authoritative SotW CDS cluster set.
//
// Invariants:
//   - Static clusters are never deleted or overwritten; attempting to redefine
//     a static cluster in cfgs returns an error without mutating active state.
//   - Unchanged dynamic clusters (equal config) are reused without rebuilding
//     connection pools.
//   - All new/changed clusters are constructed before swapping; on any error,
//     newly built clusters are closed and active state stays untouched.
//   - Replaced or removed dynamic clusters enter retiring so in-flight requests
//     finish without pool errors.
func (m *Manager) SyncDynamic(cfgs []config.Cluster) error {
	seen := make(map[string]struct{}, len(cfgs))
	for _, cfg := range cfgs {
		if cfg.Name == "" {
			return fmt.Errorf("cds: cluster name is required")
		}
		if _, dup := seen[cfg.Name]; dup {
			return fmt.Errorf("cds: duplicate cluster %q", cfg.Name)
		}
		seen[cfg.Name] = struct{}{}
	}

	m.mu.RLock()
	for _, cfg := range cfgs {
		if _, isStatic := m.static[cfg.Name]; isStatic {
			m.mu.RUnlock()
			return fmt.Errorf("cds: cluster %q is static and cannot be modified by dynamic CDS", cfg.Name)
		}
	}
	snapshot := make(map[string]*Cluster, len(m.clusters))
	for k, v := range m.clusters {
		snapshot[k] = v
	}
	m.mu.RUnlock()

	next := make(map[string]*Cluster, len(cfgs))
	built := make([]*Cluster, 0)
	for _, cfg := range cfgs {
		if existing, ok := snapshot[cfg.Name]; ok && equalClusterConfig(existing.cfg, cfg) {
			next[cfg.Name] = existing
			continue
		}
		c, err := NewClusterWithSecrets(cfg, m.scope, m.secretStore())
		if err != nil {
			for _, b := range built {
				b.Close()
			}
			return err
		}
		if m.isBlockPrivateIPs() {
			c.SetBlockPrivateIPs(true)
		}
		built = append(built, c)
		next[cfg.Name] = c
	}

	var toRetire []*Cluster
	m.mu.Lock()
	for name, old := range m.clusters {
		if _, isStatic := m.static[name]; isStatic {
			continue
		}
		if _, kept := next[name]; !kept {
			delete(m.clusters, name)
			toRetire = append(toRetire, old)
		}
	}
	for name, nc := range next {
		if old := m.clusters[name]; old != nil && old != nc {
			toRetire = append(toRetire, old)
		}
		m.clusters[name] = nc
	}
	m.mu.Unlock()

	for _, old := range toRetire {
		m.retire(old)
	}
	return nil
}

// UpsertDynamic adds or updates a single dynamic cluster in O(1). Unchanged
// clusters (equal config) reuse their existing connection pool; replaced
// clusters enter retiring so in-flight requests drain cleanly.
func (m *Manager) UpsertDynamic(cfg config.Cluster) error {
	if cfg.Name == "" {
		return fmt.Errorf("cds: cluster name is required")
	}

	m.mu.RLock()
	if _, isStatic := m.static[cfg.Name]; isStatic {
		m.mu.RUnlock()
		return fmt.Errorf("cds: cluster %q is static and cannot be modified dynamically", cfg.Name)
	}
	existing := m.clusters[cfg.Name]
	m.mu.RUnlock()

	if existing != nil && equalClusterConfig(existing.cfg, cfg) {
		return nil
	}

	nc, err := NewClusterWithSecrets(cfg, m.scope, m.secretStore())
	if err != nil {
		return err
	}
	if m.isBlockPrivateIPs() {
		nc.SetBlockPrivateIPs(true)
	}

	m.mu.Lock()
	if _, isStatic := m.static[cfg.Name]; isStatic {
		m.mu.Unlock()
		nc.Close()
		return fmt.Errorf("cds: cluster %q is static and cannot be modified dynamically", cfg.Name)
	}
	old := m.clusters[cfg.Name]
	m.clusters[cfg.Name] = nc
	m.mu.Unlock()

	if old != nil && old != nc {
		m.retire(old)
	}
	return nil
}

// Remove deletes a dynamic cluster and retires it.
func (m *Manager) Remove(name string) {
	m.mu.Lock()
	if _, isStatic := m.static[name]; isStatic {
		m.mu.Unlock()
		return
	}
	cluster := m.clusters[name]
	delete(m.clusters, name)
	m.mu.Unlock()
	if cluster != nil {
		m.retire(cluster)
	}
}

func equalClusterConfig(a, b config.Cluster) bool {
	if strings.EqualFold(a.Type, "EDS") && strings.EqualFold(b.Type, "EDS") {
		a.LoadAssignment = config.LoadAssignment{}
		b.LoadAssignment = config.LoadAssignment{}
	}
	return reflect.DeepEqual(a, b)
}

func (m *Manager) retire(c *Cluster) {
	c.stopHealthCheckers()

	m.mu.Lock()
	select {
	case <-m.done:
		m.mu.Unlock()
		c.Close()
		return
	default:
	}
	m.retiring[c] = struct{}{}
	grace := m.retireGrace
	maxWait := m.retireMaxWait
	m.wg.Add(1)
	m.mu.Unlock()

	go func() {
		defer m.wg.Done()
		defer func() {
			m.mu.Lock()
			delete(m.retiring, c)
			m.mu.Unlock()
			c.Close()
		}()

		if grace > 0 {
			timer := time.NewTimer(grace)
			select {
			case <-m.done:
				timer.Stop()
				return
			case <-timer.C:
			}
		}

		if c.ActiveRequests() == 0 {
			return
		}

		var deadline <-chan time.Time
		if maxWait > 0 {
			t := time.NewTimer(maxWait)
			defer t.Stop()
			deadline = t.C
		}
		ticker := time.NewTicker(retirePollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-m.done:
				return
			case <-deadline:
				return
			case <-ticker.C:
				if c.ActiveRequests() == 0 {
					return
				}
			}
		}
	}()
}

// RetiringCount returns the number of clusters currently retiring.
func (m *Manager) RetiringCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.retiring)
}

// StaticNames returns static cluster names in sorted order.
func (m *Manager) StaticNames() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]string, 0, len(m.static))
	for name := range m.static {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// Get returns a cluster by name.
func (m *Manager) Get(name string) *Cluster {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.clusters[name]
}

// Names returns cluster names in sorted order.
func (m *Manager) Names() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]string, 0, len(m.clusters))
	for name := range m.clusters {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// Snapshot returns all active clusters sorted by name.
func (m *Manager) Snapshot() []ClusterSnapshot {
	m.mu.RLock()
	clusters := make([]*Cluster, 0, len(m.clusters))
	for _, c := range m.clusters {
		clusters = append(clusters, c)
	}
	m.mu.RUnlock()

	out := make([]ClusterSnapshot, 0, len(clusters))
	for _, c := range clusters {
		out = append(out, c.Snapshot())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Close closes every active and retiring cluster.
func (m *Manager) Close() {
	m.closeOnce.Do(func() {
		close(m.done)
	})

	m.mu.Lock()
	clusters := make([]*Cluster, 0, len(m.clusters)+len(m.retiring))
	for _, c := range m.clusters {
		clusters = append(clusters, c)
	}
	for c := range m.retiring {
		clusters = append(clusters, c)
	}
	m.clusters = make(map[string]*Cluster)
	m.retiring = make(map[*Cluster]struct{})
	m.mu.Unlock()

	for _, c := range clusters {
		c.Close()
	}
	m.wg.Wait()
}
