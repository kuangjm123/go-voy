// Package xds defines the dynamic resource discovery boundary. The runtime
// currently loads static resources; this package is the integration point for
// LDS/CDS/RDS/EDS/ADS in a later phase. It intentionally contains no gRPC
// dependency so the static build stays small.
package xds

import (
	"sort"
	"sync"
)

// TypeURL identifies a resource type.
type TypeURL string

const (
	ListenerType TypeURL = "type.googleapis.com/envoy.config.listener.v3.Listener"
	ClusterType  TypeURL = "type.googleapis.com/envoy.config.cluster.v3.Cluster"
	RouteType    TypeURL = "type.googleapis.com/envoy.config.route.v3.RouteConfiguration"
	EndpointType TypeURL = "type.googleapis.com/envoy.config.endpoint.v3.ClusterLoadAssignment"
	SecretType   TypeURL = "type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.Secret"
)

// Resource is one versioned xDS resource.
type Resource struct {
	Name     string
	Version  string
	Resource any
}

// Update is delivered to a watcher when a resource set changes.
type Update struct {
	TypeURL   TypeURL
	Version   string
	Resources []Resource
	Err       error
}

// Watcher receives resource updates.
type Watcher interface {
	OnUpdate(Update)
}

// Client is an ADS or per-type xDS subscription. Watch returns a cancel
// function and an error if the subscription cannot be established.
type Client interface {
	Watch(typeURL TypeURL, names []string, watcher Watcher) (cancel func(), err error)
	Close() error
}

// Cache is an in-memory versioned resource store. It is useful for tests and
// for bridging a future ADS client into the static server wiring.
type Cache struct {
	mu        sync.RWMutex
	resources map[TypeURL]map[string]Resource
	versions  map[TypeURL]string
}

// NewCache creates an empty cache.
func NewCache() *Cache {
	return &Cache{
		resources: make(map[TypeURL]map[string]Resource),
		versions:  make(map[TypeURL]string),
	}
}

// Set replaces all resources of one type with version.
func (c *Cache) Set(typeURL TypeURL, version string, resources []Resource) {
	c.mu.Lock()
	defer c.mu.Unlock()
	set := make(map[string]Resource, len(resources))
	for _, resource := range resources {
		set[resource.Name] = resource
	}
	c.resources[typeURL] = set
	c.versions[typeURL] = version
}

// Get returns resources of one type sorted by name.
func (c *Cache) Get(typeURL TypeURL) []Resource {
	c.mu.RLock()
	defer c.mu.RUnlock()
	set := c.resources[typeURL]
	out := make([]Resource, 0, len(set))
	for _, resource := range set {
		out = append(out, resource)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Version returns the last version for a type.
func (c *Cache) Version(typeURL TypeURL) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.versions[typeURL]
}

// Snapshot returns the whole cache for config dump.
func (c *Cache) Snapshot() map[TypeURL][]Resource {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make(map[TypeURL][]Resource, len(c.resources))
	for typeURL, set := range c.resources {
		resources := make([]Resource, 0, len(set))
		for _, resource := range set {
			resources = append(resources, resource)
		}
		sort.Slice(resources, func(i, j int) bool { return resources[i].Name < resources[j].Name })
		out[typeURL] = resources
	}
	return out
}
