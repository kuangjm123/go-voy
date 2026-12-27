// Package store implements go-voy's incremental RWMutex-backed Delta xDS
// applier. Every DeltaDiscoveryResponse frame is pre-decoded and validated
// lock-free, then applied atomically under a single WLock in two phases
// (Updates bottom-up, then Removals top-down) with O(1) map writes, local
// per-RouteConfig route recompilation, and graceful Cluster/Listener retiring.
package store

import (
	"fmt"
	"sort"
	"strings"
	"sync"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/aigw"
	"go-voy/pkg/config"
	"go-voy/pkg/routegroup"
	"go-voy/pkg/router"
	"go-voy/pkg/secret"
	"go-voy/pkg/upstream"
	"go-voy/pkg/xds"
	"go-voy/pkg/xds/ads"
)

// Options wires the runtime managers into the Delta xDS Store.
type Options struct {
	Clusters     *upstream.Manager
	RouteHandles map[string]*router.ProviderHandle
	Secrets      *secret.Store
	AIGW         *aigw.SnapshotStore
	Security     *aigw.SecurityPolicy
	OnListeners  func([]config.Listener) error
}

// Status is the admin-facing view of Store state.
type Status struct {
	ActiveGeneration uint64                 `json:"active_generation"`
	Clusters         []string               `json:"clusters,omitempty"`
	Listeners        []string               `json:"listeners,omitempty"`
	Endpoints        []string               `json:"endpoints,omitempty"`
	RouteConfigs     []string               `json:"route_configs,omitempty"`
	Secrets          []secret.RedactedEntry `json:"secrets,omitempty"`
	RouteCount       int                    `json:"route_count"`
	LastDiagnostics  []xds.Diagnostic       `json:"last_diagnostics,omitempty"`
}

// Store implements ads.DeltaApplier with O(1) incremental updates.
type Store struct {
	clusters    *upstream.Manager
	secrets     *secret.Store
	aigwStore   *aigw.SnapshotStore
	security    *aigw.SecurityPolicy
	onListeners func([]config.Listener) error

	mu               sync.RWMutex
	activeGeneration uint64
	routeHandles     map[string]*router.ProviderHandle
	clusterConfigs   map[string]config.Cluster
	endpoints        map[string]config.LoadAssignment
	routes           map[string]*storedRoute
	routesByRC       map[string]map[string]*storedRoute
	listeners        map[string]config.Listener
	routeGroups      map[string]*routegroup.Group
	vkKeyIDByResKey  map[string]string
	lastDiagnostics  []xds.Diagnostic
}

// New creates a Delta xDS Store.
func New(opts Options) *Store {
	handles := make(map[string]*router.ProviderHandle, len(opts.RouteHandles))
	for k, v := range opts.RouteHandles {
		handles[k] = v
	}
	return &Store{
		clusters:        opts.Clusters,
		secrets:         opts.Secrets,
		aigwStore:       opts.AIGW,
		security:        opts.Security,
		onListeners:     opts.OnListeners,
		routeHandles:    handles,
		clusterConfigs:  make(map[string]config.Cluster),
		endpoints:       make(map[string]config.LoadAssignment),
		routes:          make(map[string]*storedRoute),
		routesByRC:      make(map[string]map[string]*storedRoute),
		listeners:       make(map[string]config.Listener),
		routeGroups:     make(map[string]*routegroup.Group),
		vkKeyIDByResKey: make(map[string]string),
	}
}

// EnsureRouteHandle returns an existing ProviderHandle for routeName or creates
// and registers one thread-safely so dynamic listeners can bind to routes.
func (s *Store) EnsureRouteHandle(routeName string) *router.ProviderHandle {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ensureRouteHandleLocked(routeName)
}

func (s *Store) ensureRouteHandleLocked(routeName string) *router.ProviderHandle {
	if h, ok := s.routeHandles[routeName]; ok {
		return h
	}
	h := router.NewProviderHandle(nil)
	s.routeHandles[routeName] = h
	return h
}

type decodedFrame struct {
	secrets     []struct{ key, ver string; entry secret.Entry }
	clusters    []struct{ key string; cfg config.Cluster }
	endpoints   []struct{ key string; la config.LoadAssignment }
	teamMembers []struct{ key string; tm *aigw.TeamMember }
	rateLimits  []struct{ key string; rl *aigw.RateLimitPolicy }
	quotas      []struct{ key string; q *aigw.QuotaPolicy }
	pools       []struct{ key string; p *aigw.ProviderPool }
	fallbacks   []struct{ key string; fb *aigw.FallbackPolicy }
	routeGroups []struct{ key, name string; g *routegroup.Group }
	virtualKeys []struct{ key string; vk *aigw.VirtualKey }
	routes      []*storedRoute
	listeners   []struct{ key, rcName string; l config.Listener }
}

// ApplyDelta implements ads.DeltaApplier.
// Invalid resources are isolated and reported in diagnostics without blocking
// valid resources in the same frame.
func (s *Store) ApplyDelta(systemVersion string, updates []ads.DeltaResource, removed []string) []xds.Diagnostic {
	var diags []xds.Diagnostic
	var frame decodedFrame

	// 1. Lock-free pre-decode & validation (minimizes WLock hold time).
	for _, dr := range updates {
		if dr.Resource == nil || dr.Resource.Kind == nil {
			diags = append(diags, xds.Diagnostic{Key: dr.Name, Error: "empty resource oneof kind"})
			continue
		}
		switch k := dr.Resource.Kind.(type) {
		case *aigwv1.Resource_Secret:
			entry, err := decodeSecretResource(k.Secret)
			if err != nil {
				diags = append(diags, xds.Diagnostic{Key: dr.Name, Error: err.Error()})
				continue
			}
			frame.secrets = append(frame.secrets, struct{ key, ver string; entry secret.Entry }{dr.Name, dr.Version, entry})

		case *aigwv1.Resource_Cluster:
			cfg, err := decodeClusterResource(k.Cluster, s.security)
			if err != nil {
				diags = append(diags, xds.Diagnostic{Key: dr.Name, Error: err.Error()})
				continue
			}
			frame.clusters = append(frame.clusters, struct{ key string; cfg config.Cluster }{dr.Name, cfg})

		case *aigwv1.Resource_Endpoint:
			la, err := decodeEndpointResource(k.Endpoint, s.security)
			if err != nil {
				diags = append(diags, xds.Diagnostic{Key: dr.Name, Error: err.Error()})
				continue
			}
			frame.endpoints = append(frame.endpoints, struct{ key string; la config.LoadAssignment }{dr.Name, la})

		case *aigwv1.Resource_TeamMember:
			tm, err := decodeTeamMember(k.TeamMember)
			if err != nil {
				diags = append(diags, xds.Diagnostic{Key: dr.Name, Error: err.Error()})
				continue
			}
			frame.teamMembers = append(frame.teamMembers, struct{ key string; tm *aigw.TeamMember }{dr.Name, tm})

		case *aigwv1.Resource_RateLimitPolicy:
			rl, err := decodeRateLimit(k.RateLimitPolicy)
			if err != nil {
				diags = append(diags, xds.Diagnostic{Key: dr.Name, Error: err.Error()})
				continue
			}
			frame.rateLimits = append(frame.rateLimits, struct{ key string; rl *aigw.RateLimitPolicy }{dr.Name, rl})

		case *aigwv1.Resource_QuotaPolicy:
			q, err := decodeQuota(k.QuotaPolicy)
			if err != nil {
				diags = append(diags, xds.Diagnostic{Key: dr.Name, Error: err.Error()})
				continue
			}
			frame.quotas = append(frame.quotas, struct{ key string; q *aigw.QuotaPolicy }{dr.Name, q})

		case *aigwv1.Resource_ProviderPool:
			p, err := decodeProviderPool(k.ProviderPool)
			if err != nil {
				diags = append(diags, xds.Diagnostic{Key: dr.Name, Error: err.Error()})
				continue
			}
			frame.pools = append(frame.pools, struct{ key string; p *aigw.ProviderPool }{dr.Name, p})

		case *aigwv1.Resource_FallbackPolicy:
			fb, err := decodeFallbackPolicy(k.FallbackPolicy, s.security)
			if err != nil {
				diags = append(diags, xds.Diagnostic{Key: dr.Name, Error: err.Error()})
				continue
			}
			frame.fallbacks = append(frame.fallbacks, struct{ key string; fb *aigw.FallbackPolicy }{dr.Name, fb})

		case *aigwv1.Resource_RouteGroup:
			name, g, err := decodeRouteGroup(k.RouteGroup)
			if err != nil {
				diags = append(diags, xds.Diagnostic{Key: dr.Name, Error: err.Error()})
				continue
			}
			frame.routeGroups = append(frame.routeGroups, struct{ key, name string; g *routegroup.Group }{dr.Name, name, g})

		case *aigwv1.Resource_VirtualKey:
			vk, err := decodeVirtualKey(k.VirtualKey)
			if err != nil {
				diags = append(diags, xds.Diagnostic{Key: dr.Name, Error: err.Error()})
				continue
			}
			frame.virtualKeys = append(frame.virtualKeys, struct{ key string; vk *aigw.VirtualKey }{dr.Name, vk})

		case *aigwv1.Resource_Route:
			sr, err := decodeRouteResource(dr.Name, k.Route)
			if err != nil {
				diags = append(diags, xds.Diagnostic{Key: dr.Name, Error: err.Error()})
				continue
			}
			frame.routes = append(frame.routes, sr)

		case *aigwv1.Resource_Listener:
			l, rcName, err := decodeListenerResource(k.Listener)
			if err != nil {
				diags = append(diags, xds.Diagnostic{Key: dr.Name, Error: err.Error()})
				continue
			}
			frame.listeners = append(frame.listeners, struct{ key, rcName string; l config.Listener }{dr.Name, rcName, l})

		default:
			diags = append(diags, xds.Diagnostic{Key: dr.Name, Error: fmt.Sprintf("unsupported resource kind %T", k)})
		}
	}

	// 2. Acquire WLock: Phase A (Updates bottom-up) -> Phase B (Removals top-down).
	var (
		dirtyRCs         = make(map[string]struct{})
		listenersDirty   bool
		orderedListeners []config.Listener
		clustersToRetire []string
		secretsToDelete  []string
		aigwOps          []func(tx *aigw.StoreTx)
	)

	s.mu.Lock()

	// --- Phase A: Updates (bottom-up) ---
	// A1. Secrets first so TLS listeners/clusters/pools see them immediately.
	for _, item := range frame.secrets {
		if s.secrets == nil {
			diags = append(diags, xds.Diagnostic{Key: item.key, Error: "secret store is not configured"})
			continue
		}
		if err := s.secrets.Upsert(item.ver, item.entry); err != nil {
			diags = append(diags, xds.Diagnostic{Key: item.key, Error: err.Error()})
			continue
		}
		// If any listener references this secret, re-trigger OnListeners so
		// listeners that waited on a secret reload cleanly.
		if len(s.listeners) > 0 {
			listenersDirty = true
		}
	}

	// A2. Clusters (UpsertDynamic preserves unchanged connection pools).
	for _, item := range frame.clusters {
		if s.clusters != nil {
			if err := s.clusters.UpsertDynamic(item.cfg); err != nil {
				diags = append(diags, xds.Diagnostic{Key: item.key, Error: err.Error()})
				continue
			}
		}
		s.clusterConfigs[item.cfg.Name] = item.cfg
		if strings.EqualFold(item.cfg.Type, "EDS") {
			if la, ok := s.endpoints[item.cfg.EDSServiceName]; ok && s.clusters != nil {
				if cl := s.clusters.Get(item.cfg.Name); cl != nil {
					if err := cl.UpdateHosts(la); err != nil {
						diags = append(diags, xds.Diagnostic{Key: item.key, Error: err.Error()})
					}
				}
			}
		}
		if item.cfg.Provider != nil {
			info := aigw.ProviderClusterInfo{
				Cluster:           item.cfg.Name,
				Provider:          item.cfg.Provider.Provider,
				BaseURL:           item.cfg.Provider.BaseURL,
				APIStyle:          item.cfg.Provider.APIStyle,
				SupportsStreaming: item.cfg.Provider.SupportsStreaming,
			}
			clName := item.cfg.Name
			aigwOps = append(aigwOps, func(tx *aigw.StoreTx) { tx.UpsertProviderCluster(clName, info) })
		} else {
			clName := item.cfg.Name
			aigwOps = append(aigwOps, func(tx *aigw.StoreTx) { tx.DeleteProviderCluster(clName) })
		}
	}

	// A3. Endpoints (EDS).
	for _, item := range frame.endpoints {
		s.endpoints[item.la.ClusterName] = item.la
		if s.clusters != nil {
			for name, cfg := range s.clusterConfigs {
				if strings.EqualFold(cfg.Type, "EDS") && cfg.EDSServiceName == item.la.ClusterName {
					if cl := s.clusters.Get(name); cl != nil {
						if err := cl.UpdateHosts(item.la); err != nil {
							diags = append(diags, xds.Diagnostic{Key: item.key, Error: err.Error()})
						}
					}
				}
			}
		}
	}

	// A4. AI Gateway domain resources (O(1) into aigwStore.ApplyBatch).
	for _, item := range frame.teamMembers {
		tm := item.tm
		aigwOps = append(aigwOps, func(tx *aigw.StoreTx) { tx.UpsertTeamMember(tm.Name, tm) })
	}
	for _, item := range frame.rateLimits {
		rl := item.rl
		aigwOps = append(aigwOps, func(tx *aigw.StoreTx) { tx.UpsertRateLimit(rl.Name, rl) })
	}
	for _, item := range frame.quotas {
		q := item.q
		aigwOps = append(aigwOps, func(tx *aigw.StoreTx) { tx.UpsertQuota(q.Name, q) })
	}
	for _, item := range frame.pools {
		p := item.p
		aigwOps = append(aigwOps, func(tx *aigw.StoreTx) { tx.UpsertPool(p.Name, p) })
	}
	for _, item := range frame.fallbacks {
		fb := item.fb
		aigwOps = append(aigwOps, func(tx *aigw.StoreTx) { tx.UpsertFallback(fb.Name, fb) })
	}
	if len(frame.routeGroups) > 0 {
		// Validate DAG across candidate route groups before committing.
		byID := make(map[string]*routegroup.Group, len(s.routeGroups)+len(frame.routeGroups))
		for _, g := range s.routeGroups {
			byID[g.ID] = g
		}
		for _, item := range frame.routeGroups {
			byID[item.g.ID] = item.g
		}
		if err := routegroup.ValidateDAG(byID); err != nil {
			for _, item := range frame.routeGroups {
				diags = append(diags, xds.Diagnostic{Key: item.key, Error: err.Error()})
			}
		} else {
			for _, item := range frame.routeGroups {
				s.routeGroups[item.name] = item.g
				name, g := item.name, item.g
				aigwOps = append(aigwOps, func(tx *aigw.StoreTx) { tx.UpsertRouteGroup(name, g) })
			}
		}
	}
	for _, item := range frame.virtualKeys {
		vk := item.vk
		s.vkKeyIDByResKey[item.key] = vk.KeyID
		aigwOps = append(aigwOps, func(tx *aigw.StoreTx) { tx.UpsertVirtualKey(vk.KeyID, vk) })
	}

	// A5. Routes (child points upward via route_config_name).
	for _, sr := range frame.routes {
		if prev, existed := s.routes[sr.key]; existed && prev.routeConfigName != sr.routeConfigName {
			if bucket := s.routesByRC[prev.routeConfigName]; bucket != nil {
				delete(bucket, sr.key)
				dirtyRCs[prev.routeConfigName] = struct{}{}
			}
		}
		s.routes[sr.key] = sr
		bucket := s.routesByRC[sr.routeConfigName]
		if bucket == nil {
			bucket = make(map[string]*storedRoute)
			s.routesByRC[sr.routeConfigName] = bucket
		}
		bucket[sr.key] = sr
		dirtyRCs[sr.routeConfigName] = struct{}{}
	}

	// A6. Listeners.
	for _, item := range frame.listeners {
		if item.rcName != "" {
			s.ensureRouteHandleLocked(item.rcName)
		}
		s.listeners[item.l.Name] = item.l
		listenersDirty = true
	}

	// --- Phase B: Removals (top-down) ---
	for _, key := range removed {
		switch {
		case strings.HasPrefix(key, "listener/"):
			name := strings.TrimPrefix(key, "listener/")
			if _, ok := s.listeners[name]; ok {
				delete(s.listeners, name)
				listenersDirty = true
			}
		case strings.HasPrefix(key, "route/"):
			if prev, ok := s.routes[key]; ok {
				delete(s.routes, key)
				if bucket := s.routesByRC[prev.routeConfigName]; bucket != nil {
					delete(bucket, key)
				}
				dirtyRCs[prev.routeConfigName] = struct{}{}
			}
		case strings.HasPrefix(key, "vk/"):
			keyID := s.vkKeyIDByResKey[key]
			if keyID == "" {
				keyID = strings.TrimPrefix(key, "vk/")
			}
			delete(s.vkKeyIDByResKey, key)
			aigwOps = append(aigwOps, func(tx *aigw.StoreTx) { tx.DeleteVirtualKey(keyID) })
		case strings.HasPrefix(key, "rg/"):
			delete(s.routeGroups, key)
			k := key
			aigwOps = append(aigwOps, func(tx *aigw.StoreTx) { tx.DeleteRouteGroup(k) })
		case strings.HasPrefix(key, "fallback/"):
			k := key
			aigwOps = append(aigwOps, func(tx *aigw.StoreTx) { tx.DeleteFallback(k) })
		case strings.HasPrefix(key, "pool/"):
			k := key
			aigwOps = append(aigwOps, func(tx *aigw.StoreTx) { tx.DeletePool(k) })
		case strings.HasPrefix(key, "quota/"):
			k := key
			aigwOps = append(aigwOps, func(tx *aigw.StoreTx) { tx.DeleteQuota(k) })
		case strings.HasPrefix(key, "ratelimit/"):
			k := key
			aigwOps = append(aigwOps, func(tx *aigw.StoreTx) { tx.DeleteRateLimit(k) })
		case strings.HasPrefix(key, "tm/"):
			k := key
			aigwOps = append(aigwOps, func(tx *aigw.StoreTx) { tx.DeleteTeamMember(k) })
		case strings.HasPrefix(key, "endpoint/"):
			epName := strings.TrimPrefix(key, "endpoint/")
			delete(s.endpoints, epName)
		case strings.HasPrefix(key, "cluster/"):
			clName := strings.TrimPrefix(key, "cluster/")
			delete(s.clusterConfigs, clName)
			clustersToRetire = append(clustersToRetire, clName)
			aigwOps = append(aigwOps, func(tx *aigw.StoreTx) { tx.DeleteProviderCluster(clName) })
		case strings.HasPrefix(key, "secret/"):
			secName := strings.TrimPrefix(key, "secret/")
			secretsToDelete = append(secretsToDelete, secName)
		}
	}

	// --- Commit O(1) AI Store updates BEFORE swapping route handles ---
	if s.aigwStore != nil && len(aigwOps) > 0 {
		s.aigwStore.ApplyBatch(func(tx *aigw.StoreTx) {
			for _, op := range aigwOps {
				op(tx)
			}
		})
	}

	// --- Locally recompile ONLY dirty RouteConfigs (zero fan-out to untouched listeners) ---
	for rcName := range dirtyRCs {
		rc := buildRouteConfigFromBucket(rcName, s.routesByRC[rcName])
		provider, err := router.NewProvider(rc)
		if err != nil {
			diags = append(diags, xds.Diagnostic{Key: "route_config/" + rcName, Error: err.Error()})
			continue
		}
		handle := s.ensureRouteHandleLocked(rcName)
		handle.Swap(provider)
	}

	if listenersDirty && s.onListeners != nil {
		names := make([]string, 0, len(s.listeners))
		for name := range s.listeners {
			names = append(names, name)
		}
		sort.Strings(names)
		orderedListeners = make([]config.Listener, 0, len(names))
		for _, name := range names {
			l := s.listeners[name]
			if s.listenerSecretsReadyLocked(l) {
				orderedListeners = append(orderedListeners, l)
			} else {
				diags = append(diags, xds.Diagnostic{
					Key:  xds.ListenerKey(name),
					Warn: "waiting for referenced TLS/CA secret before activating listener",
				})
			}
		}
	}

	s.activeGeneration++
	if len(diags) > 0 {
		s.lastDiagnostics = append([]xds.Diagnostic(nil), diags...)
	} else {
		s.lastDiagnostics = nil
	}
	onListeners := s.onListeners
	s.mu.Unlock()

	// --- Post-swap lifecycle actions (retire old clusters / update listeners / delete old secrets) ---
	if listenersDirty && onListeners != nil {
		if err := onListeners(orderedListeners); err != nil {
			diags = append(diags, xds.Diagnostic{Key: "listeners", Error: err.Error()})
		}
	}
	if s.clusters != nil {
		for _, name := range clustersToRetire {
			s.clusters.Remove(name)
		}
	}
	if s.secrets != nil {
		for _, name := range secretsToDelete {
			s.secrets.Delete(name)
		}
	}

	return diags
}

func (s *Store) listenerSecretsReadyLocked(l config.Listener) bool {
	if s.secrets == nil {
		return true
	}
	checkTLS := func(t *config.DownstreamTLSConfig) bool {
		if t == nil {
			return true
		}
		if t.ServerCertificateSecret != "" && !s.secrets.Has(t.ServerCertificateSecret, secret.KindTLSCertificate) {
			return false
		}
		if t.ValidationContextSecret != "" && !s.secrets.Has(t.ValidationContextSecret, secret.KindValidationContext) {
			return false
		}
		return true
	}
	if !checkTLS(l.TLS) {
		return false
	}
	for _, fc := range l.FilterChains {
		if !checkTLS(fc.TLS) {
			return false
		}
	}
	return true
}

func buildRouteConfigFromBucket(rcName string, bucket map[string]*storedRoute) *config.RouteConfig {
	byVH := make(map[string][]*storedRoute)
	vhDomains := make(map[string][]string)
	for _, sr := range bucket {
		byVH[sr.vhostName] = append(byVH[sr.vhostName], sr)
		if _, ok := vhDomains[sr.vhostName]; !ok {
			vhDomains[sr.vhostName] = sr.domains
		}
	}
	vhNames := make([]string, 0, len(byVH))
	for name := range byVH {
		vhNames = append(vhNames, name)
	}
	sort.Strings(vhNames)

	vhs := make([]config.VirtualHost, 0, len(vhNames))
	for _, vhName := range vhNames {
		list := byVH[vhName]
		sort.Slice(list, func(i, j int) bool {
			if list[i].order != list[j].order {
				return list[i].order < list[j].order
			}
			return list[i].route.Name < list[j].route.Name
		})
		routes := make([]config.Route, 0, len(list))
		for _, sr := range list {
			routes = append(routes, sr.route)
		}
		vhs = append(vhs, config.VirtualHost{
			Name:    vhName,
			Domains: vhDomains[vhName],
			Routes:  routes,
		})
	}
	return &config.RouteConfig{
		Name:         rcName,
		VirtualHosts: vhs,
	}
}

// Status returns an admin-facing snapshot of the Store.
func (s *Store) Status() Status {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := Status{
		ActiveGeneration: s.activeGeneration,
		RouteCount:       len(s.routes),
		LastDiagnostics:  append([]xds.Diagnostic(nil), s.lastDiagnostics...),
	}
	for name := range s.clusterConfigs {
		out.Clusters = append(out.Clusters, name)
	}
	sort.Strings(out.Clusters)
	for name := range s.listeners {
		out.Listeners = append(out.Listeners, name)
	}
	sort.Strings(out.Listeners)
	for name := range s.endpoints {
		out.Endpoints = append(out.Endpoints, name)
	}
	sort.Strings(out.Endpoints)
	for name := range s.routesByRC {
		out.RouteConfigs = append(out.RouteConfigs, name)
	}
	sort.Strings(out.RouteConfigs)
	if s.secrets != nil {
		out.Secrets = s.secrets.SnapshotRedacted()
	}
	return out
}
