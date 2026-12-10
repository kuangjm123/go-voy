package upstream

import (
	"sort"
	"sync"

	"go-voy/pkg/config"
	"go-voy/pkg/stats"
)

// Manager owns all clusters. The router asks it for a cluster by name, and the
// admin server asks it for a snapshot. It maps to Upstream::ClusterManagerImpl.
type Manager struct {
	mu       sync.RWMutex
	clusters map[string]*Cluster
	scope    *stats.Scope
}

// NewManager creates an empty cluster manager.
func NewManager(root *stats.Scope) *Manager {
	return &Manager{
		clusters: make(map[string]*Cluster),
		scope:    root,
	}
}

// AddOrUpdate creates a cluster and atomically swaps it in. The old cluster is
// closed after the swap.
func (m *Manager) AddOrUpdate(cfg config.Cluster) error {
	cluster, err := NewCluster(cfg, m.scope)
	if err != nil {
		return err
	}
	m.mu.Lock()
	old := m.clusters[cfg.Name]
	m.clusters[cfg.Name] = cluster
	m.mu.Unlock()
	if old != nil {
		old.Close()
	}
	return nil
}

// Remove deletes and closes a cluster.
func (m *Manager) Remove(name string) {
	m.mu.Lock()
	cluster := m.clusters[name]
	delete(m.clusters, name)
	m.mu.Unlock()
	if cluster != nil {
		cluster.Close()
	}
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

// Snapshot returns all clusters sorted by name.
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

// Close closes every cluster.
func (m *Manager) Close() {
	m.mu.Lock()
	clusters := make([]*Cluster, 0, len(m.clusters))
	for _, c := range m.clusters {
		clusters = append(clusters, c)
	}
	m.clusters = make(map[string]*Cluster)
	m.mu.Unlock()

	for _, c := range clusters {
		c.Close()
	}
}
