// Package coordinator stages decoded CDS and RDS resources, enforces
// cross-resource dependency checks, drives warming and last-known-good
// semantics, and atomically publishes updates into upstream.Manager and
// router.ProviderHandle.
package coordinator

import (
	"fmt"
	"sort"
	"strings"
	"sync"

	clusterv3 "github.com/envoyproxy/go-control-plane/envoy/config/cluster/v3"
	routev3 "github.com/envoyproxy/go-control-plane/envoy/config/route/v3"
	"google.golang.org/protobuf/proto"

	"go-voy/pkg/config"
	"go-voy/pkg/router"
	"go-voy/pkg/upstream"
	"go-voy/pkg/xds"
	"go-voy/pkg/xds/ads"
	"go-voy/pkg/xds/decode"
)

// WarmingObserver is notified whenever a type's warming state changes.
type WarmingObserver func(typeURL xds.TypeURL, warming bool)

// Status is the admin-facing view of coordinator state.
type Status struct {
	ActiveGeneration uint64            `json:"active_generation"`
	WarmingReasons   map[string]string `json:"warming_reasons,omitempty"`
	LastErrors       map[string]string `json:"last_errors,omitempty"`
	StagedClusters   []string          `json:"staged_clusters,omitempty"`
	StagedRoutes     []string          `json:"staged_routes,omitempty"`
}

// Coordinator implements ads.Applier for standard CDS and RDS resources.
type Coordinator struct {
	clusters     *upstream.Manager
	routeHandles map[string]*router.ProviderHandle
	onWarming    WarmingObserver

	mu               sync.RWMutex
	activeGeneration uint64
	cdsVersion       string
	rdsVersion       string
	stagedClusters   []string
	stagedRoutes     map[string]*config.RouteConfig
	warmingReasons   map[xds.TypeURL]string
	lastErrors       map[xds.TypeURL]string
}

// New creates a Coordinator wired to the shared upstream.Manager and a map of
// route_config_name -> *router.ProviderHandle.
func New(clusters *upstream.Manager, routeHandles map[string]*router.ProviderHandle, onWarming WarmingObserver) *Coordinator {
	handles := make(map[string]*router.ProviderHandle, len(routeHandles))
	for k, v := range routeHandles {
		handles[k] = v
	}
	return &Coordinator{
		clusters:       clusters,
		routeHandles:   handles,
		onWarming:      onWarming,
		stagedRoutes:   make(map[string]*config.RouteConfig),
		warmingReasons: make(map[xds.TypeURL]string),
		lastErrors:     make(map[xds.TypeURL]string),
	}
}

// Factory implements ads.MessageFactory for M1 standard resources (CDS, RDS).
func Factory(typeURL xds.TypeURL) proto.Message {
	switch typeURL {
	case xds.ClusterType:
		return &clusterv3.Cluster{}
	case xds.RouteType:
		return &routev3.RouteConfiguration{}
	default:
		return nil
	}
}

// SetWarmingObserver attaches or replaces the warming callback.
func (c *Coordinator) SetWarmingObserver(fn WarmingObserver) {
	c.mu.Lock()
	c.onWarming = fn
	c.mu.Unlock()
}

// Apply implements ads.Applier. An error return causes ads.Client to send a
// NACK and leaves active runtime configuration untouched.
func (c *Coordinator) Apply(typeURL xds.TypeURL, version string, resources []ads.Resource) error {
	switch typeURL {
	case xds.ClusterType:
		return c.applyCDS(version, resources)
	case xds.RouteType:
		return c.applyRDS(version, resources)
	default:
		return fmt.Errorf("coordinator: unsupported type %q", typeURL)
	}
}

func (c *Coordinator) applyCDS(version string, resources []ads.Resource) error {
	decoded := make([]config.Cluster, 0, len(resources))
	names := make([]string, 0, len(resources))
	for _, res := range resources {
		clusterCfg, err := decode.Cluster(res.Message)
		if err != nil {
			c.recordError(xds.ClusterType, err.Error())
			return err
		}
		decoded = append(decoded, clusterCfg)
		names = append(names, clusterCfg.Name)
	}
	sort.Strings(names)

	if err := c.clusters.SyncDynamic(decoded); err != nil {
		c.recordError(xds.ClusterType, err.Error())
		return err
	}

	c.mu.Lock()
	c.cdsVersion = version
	c.stagedClusters = names
	delete(c.lastErrors, xds.ClusterType)
	delete(c.warmingReasons, xds.ClusterType)
	c.activeGeneration++
	obs := c.onWarming
	c.mu.Unlock()

	if obs != nil {
		obs(xds.ClusterType, false)
	}

	// Re-evaluate any staged RDS configurations waiting on new clusters.
	c.reconcileRoutes()
	return nil
}

func (c *Coordinator) applyRDS(version string, resources []ads.Resource) error {
	decoded := make(map[string]*config.RouteConfig, len(resources))
	compiled := make(map[string]*router.Provider, len(resources))
	for _, res := range resources {
		rc, err := decode.RouteConfig(res.Message)
		if err != nil {
			c.recordError(xds.RouteType, err.Error())
			return err
		}
		provider, err := router.NewProvider(rc)
		if err != nil {
			c.recordError(xds.RouteType, err.Error())
			return err
		}
		decoded[rc.Name] = rc
		compiled[rc.Name] = provider
	}

	c.mu.Lock()
	c.rdsVersion = version
	delete(c.lastErrors, xds.RouteType)
	for name := range c.routeHandles {
		if rc, ok := decoded[name]; ok {
			c.stagedRoutes[name] = rc
		} else {
			delete(c.stagedRoutes, name)
		}
	}
	c.mu.Unlock()

	c.reconcileRoutesWithCompiled(compiled)
	return nil
}

func (c *Coordinator) reconcileRoutes() {
	c.reconcileRoutesWithCompiled(nil)
}

func (c *Coordinator) reconcileRoutesWithCompiled(precompiled map[string]*router.Provider) {
	c.mu.Lock()
	if len(c.routeHandles) == 0 {
		delete(c.warmingReasons, xds.RouteType)
		obs := c.onWarming
		c.mu.Unlock()
		if obs != nil {
			obs(xds.RouteType, false)
		}
		return
	}

	routeNames := make([]string, 0, len(c.routeHandles))
	for name := range c.routeHandles {
		routeNames = append(routeNames, name)
	}
	sort.Strings(routeNames)

	var warmingProblems []string
	swappedAny := false

	for _, name := range routeNames {
		handle := c.routeHandles[name]
		rc, ok := c.stagedRoutes[name]
		if !ok {
			warmingProblems = append(warmingProblems, fmt.Sprintf("route_config %q not yet received", name))
			continue
		}
		if missing := c.missingClusters(rc); len(missing) > 0 {
			warmingProblems = append(warmingProblems,
				fmt.Sprintf("route_config %q waiting for cluster(s): %s", name, strings.Join(missing, ", ")))
			continue
		}
		var provider *router.Provider
		if precompiled != nil {
			provider = precompiled[name]
		}
		if provider == nil {
			var err error
			provider, err = router.NewProvider(rc)
			if err != nil {
				warmingProblems = append(warmingProblems, fmt.Sprintf("route_config %q compile: %v", name, err))
				continue
			}
		}
		handle.Swap(provider)
		swappedAny = true
	}

	if swappedAny {
		c.activeGeneration++
	}
	warming := len(warmingProblems) > 0
	if warming {
		c.warmingReasons[xds.RouteType] = strings.Join(warmingProblems, "; ")
	} else {
		delete(c.warmingReasons, xds.RouteType)
	}
	obs := c.onWarming
	c.mu.Unlock()

	if obs != nil {
		obs(xds.RouteType, warming)
	}
}

func (c *Coordinator) missingClusters(rc *config.RouteConfig) []string {
	seen := make(map[string]struct{})
	var missing []string
	for _, vh := range rc.VirtualHosts {
		for _, r := range vh.Routes {
			name := r.Route.Cluster
			if _, ok := seen[name]; ok {
				continue
			}
			seen[name] = struct{}{}
			if c.clusters.Get(name) == nil {
				missing = append(missing, name)
			}
		}
	}
	sort.Strings(missing)
	return missing
}

func (c *Coordinator) recordError(typeURL xds.TypeURL, reason string) {
	c.mu.Lock()
	c.lastErrors[typeURL] = reason
	c.mu.Unlock()
}

// Status returns a snapshot of coordinator generation, warming reasons and errors.
func (c *Coordinator) Status() Status {
	c.mu.RLock()
	defer c.mu.RUnlock()

	out := Status{
		ActiveGeneration: c.activeGeneration,
		StagedClusters:   append([]string(nil), c.stagedClusters...),
	}
	if len(c.warmingReasons) > 0 {
		out.WarmingReasons = make(map[string]string, len(c.warmingReasons))
		for k, v := range c.warmingReasons {
			out.WarmingReasons[string(k)] = v
		}
	}
	if len(c.lastErrors) > 0 {
		out.LastErrors = make(map[string]string, len(c.lastErrors))
		for k, v := range c.lastErrors {
			out.LastErrors[string(k)] = v
		}
	}
	if len(c.stagedRoutes) > 0 {
		out.StagedRoutes = make([]string, 0, len(c.stagedRoutes))
		for k := range c.stagedRoutes {
			out.StagedRoutes = append(out.StagedRoutes, k)
		}
		sort.Strings(out.StagedRoutes)
	}
	return out
}
