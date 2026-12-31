// Package store implements go-voy's incremental atomic.Pointer-backed Delta xDS
// applier. Every DeltaDiscoveryResponse frame is pre-decoded and validated
// lock-free, prepared under a control-plane-only applyMu (never contended by
// data-plane request reads or Admin Status reads), and published atomically as
// a single coherent *bundle.RuntimeBundle backed by sharded COWMaps.
package store

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/aigw"
	"go-voy/pkg/bundle"
	"go-voy/pkg/config"
	"go-voy/pkg/cowmap"
	"go-voy/pkg/routegroup"
	"go-voy/pkg/router"
	"go-voy/pkg/secret"
	"go-voy/pkg/upstream"
	"go-voy/pkg/xds"
	"go-voy/pkg/xds/ads"
)

// Options wires the runtime managers into the Delta xDS Store.
type Options struct {
	Clusters    *upstream.Manager
	Secrets     *secret.Store
	Bundles     *bundle.Store
	Security    *aigw.SecurityPolicy
	OnListeners func([]config.Listener) error
	OnRoutes    func(rcName string, provider *router.Provider)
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

// Store implements ads.DeltaApplier with sharded-COW atomic.Pointer publishing.
type Store struct {
	clusters    *upstream.Manager
	secrets     *secret.Store
	bundles     *bundle.Store
	security    *aigw.SecurityPolicy
	onListeners func([]config.Listener) error
	onRoutes    func(rcName string, provider *router.Provider)

	// applyMu serializes control-plane ApplyDelta frames only. Neither the
	// data-plane hot path nor Admin Status() ever acquires applyMu.
	applyMu          sync.Mutex
	activeGeneration uint64
	clusterConfigs   map[string]config.Cluster
	endpoints        map[string]config.LoadAssignment
	routes           map[string]*storedRoute
	routesByRC       map[string]map[string]*storedRoute
	listeners        map[string]config.Listener
	routeGroups      map[string]*routegroup.Group
	vkKeyIDByResKey  map[string]string
	lastDiagnostics  []xds.Diagnostic

	// statusPtr holds an immutable admin Status snapshot published lock-free
	// alongside every RuntimeBundle update.
	statusPtr atomic.Pointer[Status]
}

// New creates a Delta xDS Store and seeds its atomic BundleStore with any
// pre-existing static Clusters and Secrets.
func New(opts Options) *Store {
	bs := opts.Bundles
	if bs == nil {
		bs = bundle.NewStore()
	}

	prev := bs.Load()
	if prev == nil {
		prev = bundle.NewEmpty()
	}
	var seedClusters map[string]*upstream.Cluster
	if opts.Clusters != nil {
		seedClusters = opts.Clusters.SnapshotClusters()
	}
	var seedSecrets map[string]*secret.Entry
	if opts.Secrets != nil {
		seedSecrets = opts.Secrets.SnapshotEntries()
	}
	if len(seedClusters) > 0 || len(seedSecrets) > 0 {
		bs.Publish(&bundle.RuntimeBundle{
			Generation: prev.Generation,
			Routes:     prev.Routes,
			AIGW:       prev.AIGW,
			Clusters:   prev.Clusters.Apply(seedClusters, nil),
			Secrets:    prev.Secrets.Apply(seedSecrets, nil),
		})
	}

	s := &Store{
		clusters:        opts.Clusters,
		secrets:         opts.Secrets,
		bundles:         bs,
		security:        opts.Security,
		onListeners:     opts.OnListeners,
		onRoutes:        opts.OnRoutes,
		clusterConfigs:  make(map[string]config.Cluster),
		endpoints:       make(map[string]config.LoadAssignment),
		routes:          make(map[string]*storedRoute),
		routesByRC:      make(map[string]map[string]*storedRoute),
		listeners:       make(map[string]config.Listener),
		routeGroups:     make(map[string]*routegroup.Group),
		vkKeyIDByResKey: make(map[string]string),
	}
	s.statusPtr.Store(&Status{})
	return s
}

// Bundles returns the atomic BundleStore updated by this Delta xDS Store.
func (s *Store) Bundles() *bundle.Store {
	return s.bundles
}

type decodedFrame struct {
	secrets     []struct{ key, ver string; entry secret.Entry }
	clusters    []struct{ key string; cfg config.Cluster }
	endpoints   []struct{ key string; la config.LoadAssignment }
	teams       []struct{ key string; team *aigw.Team }
	pricing     *struct{ key string; cat *aigw.PricingCatalog; rp *aigw.RuntimePricing }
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
// valid resources in the same frame. Valid updates and removals are prepared
// off the hot path and published atomically via a single atomic.Pointer swap
// on BundleStore.
func (s *Store) ApplyDelta(systemVersion string, updates []ads.DeltaResource, removed []string) []xds.Diagnostic {
	var diags []xds.Diagnostic
	var frame decodedFrame

	// 1. Lock-free pre-decode & single-resource validation.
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

		case *aigwv1.Resource_TeamConfig:
			team, err := decodeTeamConfig(k.TeamConfig)
			if err != nil {
				diags = append(diags, xds.Diagnostic{Key: dr.Name, Error: err.Error()})
				continue
			}
			frame.teams = append(frame.teams, struct{ key string; team *aigw.Team }{dr.Name, team})

		case *aigwv1.Resource_PricingCatalog:
			cat, rp, err := decodePricingCatalog(k.PricingCatalog)
			if err != nil {
				diags = append(diags, xds.Diagnostic{Key: dr.Name, Error: err.Error()})
				continue
			}
			frame.pricing = &struct{ key string; cat *aigw.PricingCatalog; rp *aigw.RuntimePricing }{dr.Name, cat, rp}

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

	// 2. Serialize control-plane state transitions (never blocks hot-path reads
	// or Admin Status() reads).
	s.applyMu.Lock()
	defer s.applyMu.Unlock()

	var (
		dirtyRCs             = make(map[string]struct{})
		listenersDirty       bool
		orderedListeners     []config.Listener
		secretUpserts        map[string]*secret.Entry
		secretDeletes        []string
		secretsToDelete      []string
		clusterUpserts       map[string]*upstream.Cluster
		clusterDeletes       []string
		clusterNamesToRemove []string
		preparedClusters     []*upstream.Cluster
		clustersToRetire     []*upstream.Cluster
		routeUpserts         map[string]*router.Provider
		aigwOps              []func(tx *aigw.StoreTx)
	)

	// --- Phase A: Prepare Updates (bottom-up) ---

	// A1. Secrets first so TLS listeners/clusters/pools see them immediately.
	for _, item := range frame.secrets {
		if s.secrets == nil {
			diags = append(diags, xds.Diagnostic{Key: item.key, Error: "secret store is not configured"})
			continue
		}
		ptr, err := s.secrets.UpsertAndGet(item.ver, item.entry)
		if err != nil {
			diags = append(diags, xds.Diagnostic{Key: item.key, Error: err.Error()})
			continue
		}
		if secretUpserts == nil {
			secretUpserts = make(map[string]*secret.Entry, len(frame.secrets))
		}
		secretUpserts[ptr.Name] = ptr
		if len(s.listeners) > 0 {
			listenersDirty = true
		}
	}

	// A2a. Record Endpoints first so same-frame EDS Cluster + Endpoint updates
	// only call UpdateHosts once with the latest LoadAssignment.
	updatedEndpoints := make(map[string]struct {
		key string
		la  config.LoadAssignment
	}, len(frame.endpoints))
	for _, item := range frame.endpoints {
		s.endpoints[item.la.ClusterName] = item.la
		updatedEndpoints[item.la.ClusterName] = struct {
			key string
			la  config.LoadAssignment
		}{key: item.key, la: item.la}
	}

	// A2b. Prepare dynamic Clusters (reusing unchanged connection pools).
	updatedClusterNames := make(map[string]struct{}, len(frame.clusters))
	for _, item := range frame.clusters {
		var cl *upstream.Cluster
		if s.clusters != nil {
			nc, reused, err := s.clusters.PrepareDynamic(item.cfg)
			if err != nil {
				diags = append(diags, xds.Diagnostic{Key: item.key, Error: err.Error()})
				continue
			}
			cl = nc
			if !reused {
				preparedClusters = append(preparedClusters, nc)
			}
			if clusterUpserts == nil {
				clusterUpserts = make(map[string]*upstream.Cluster, len(frame.clusters))
			}
			clusterUpserts[item.cfg.Name] = nc
		}
		s.clusterConfigs[item.cfg.Name] = item.cfg
		updatedClusterNames[item.cfg.Name] = struct{}{}

		if strings.EqualFold(item.cfg.Type, "EDS") && cl != nil {
			if la, ok := s.endpoints[item.cfg.EDSServiceName]; ok {
				if err := cl.UpdateHosts(la); err != nil {
					diags = append(diags, xds.Diagnostic{Key: item.key, Error: err.Error()})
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

	// A3. Apply EDS updates to existing EDS clusters not already updated in A2b.
	if s.clusters != nil && len(updatedEndpoints) > 0 {
		for name, cfg := range s.clusterConfigs {
			if _, alreadyUpdated := updatedClusterNames[name]; alreadyUpdated {
				continue
			}
			if !strings.EqualFold(cfg.Type, "EDS") {
				continue
			}
			epItem, ok := updatedEndpoints[cfg.EDSServiceName]
			if !ok {
				continue
			}
			if cl := s.clusters.Get(name); cl != nil {
				if err := cl.UpdateHosts(epItem.la); err != nil {
					diags = append(diags, xds.Diagnostic{Key: epItem.key, Error: err.Error()})
				}
			}
		}
	}

	// A4. AI Gateway domain resources.
	for _, item := range frame.teams {
		t := item.team
		aigwOps = append(aigwOps, func(tx *aigw.StoreTx) { tx.UpsertTeam(t.TeamID, t) })
	}
	if frame.pricing != nil {
		cat, rp := frame.pricing.cat, frame.pricing.rp
		aigwOps = append(aigwOps, func(tx *aigw.StoreTx) { tx.SetPricingCatalog(cat, rp) })
	}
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
		case strings.HasPrefix(key, "team/"):
			teamID := strings.TrimPrefix(key, "team/")
			aigwOps = append(aigwOps, func(tx *aigw.StoreTx) { tx.DeleteTeam(teamID) })
		case strings.HasPrefix(key, "pricing/"):
			aigwOps = append(aigwOps, func(tx *aigw.StoreTx) { tx.SetPricingCatalog(nil, nil) })
		case strings.HasPrefix(key, "tm/"):
			k := key
			aigwOps = append(aigwOps, func(tx *aigw.StoreTx) { tx.DeleteTeamMember(k) })
		case strings.HasPrefix(key, "endpoint/"):
			epName := strings.TrimPrefix(key, "endpoint/")
			delete(s.endpoints, epName)
		case strings.HasPrefix(key, "cluster/"):
			clName := strings.TrimPrefix(key, "cluster/")
			delete(s.clusterConfigs, clName)
			clusterDeletes = append(clusterDeletes, clName)
			clusterNamesToRemove = append(clusterNamesToRemove, clName)
			aigwOps = append(aigwOps, func(tx *aigw.StoreTx) { tx.DeleteProviderCluster(clName) })
		case strings.HasPrefix(key, "secret/"):
			secName := strings.TrimPrefix(key, "secret/")
			secretDeletes = append(secretDeletes, secName)
			secretsToDelete = append(secretsToDelete, secName)
		}
	}

	// --- Compile ONLY dirty RouteConfigs before atomic publish ---
	for rcName := range dirtyRCs {
		rc := buildRouteConfigFromBucket(rcName, s.routesByRC[rcName])
		provider, err := router.NewProvider(rc)
		if err != nil {
			diags = append(diags, xds.Diagnostic{Key: "route_config/" + rcName, Error: err.Error()})
			continue
		}
		if routeUpserts == nil {
			routeUpserts = make(map[string]*router.Provider, len(dirtyRCs))
		}
		routeUpserts[rcName] = provider
		if s.onRoutes != nil {
			s.onRoutes(rcName, provider)
		}
	}

	// --- Commit prepared clusters into Manager (old clusters retired post-publish) ---
	committedClusters := make([]*upstream.Cluster, 0, len(preparedClusters))
	if s.clusters != nil {
		for _, nc := range preparedClusters {
			old, err := s.clusters.CommitDynamic(nc)
			if err != nil {
				nc.Close()
				delete(clusterUpserts, nc.Name())
				diags = append(diags, xds.Diagnostic{Key: xds.ClusterKey(nc.Name()), Error: err.Error()})
				continue
			}
			committedClusters = append(committedClusters, nc)
			if old != nil {
				clustersToRetire = append(clustersToRetire, old)
			}
		}
	}

	// --- Stage 2: Build & ATOMICALLY publish unified RuntimeBundle ---
	s.activeGeneration++
	prevBundle := s.bundles.Load()
	if prevBundle == nil {
		prevBundle = bundle.NewEmpty()
	}
	nextAIGW := prevBundle.AIGW
	if len(aigwOps) > 0 {
		var tx aigw.StoreTx
		for _, op := range aigwOps {
			op(&tx)
		}
		nextAIGW = tx.ApplyTo(prevBundle.AIGW, s.activeGeneration)
	}
	nextBundle := &bundle.RuntimeBundle{
		Generation: s.activeGeneration,
		Routes:     applyCOW(prevBundle.Routes, routeUpserts, nil, 8),
		AIGW:       nextAIGW,
		Clusters:   applyCOW(prevBundle.Clusters, clusterUpserts, clusterDeletes, 16),
		Secrets:    applyCOW(prevBundle.Secrets, secretUpserts, secretDeletes, 16),
	}
	s.bundles.Publish(nextBundle)

	// --- Prepare ordered listeners against the newly published secret set ---
	if listenersDirty && s.onListeners != nil {
		names := make([]string, 0, len(s.listeners))
		for name := range s.listeners {
			names = append(names, name)
		}
		sort.Strings(names)
		orderedListeners = make([]config.Listener, 0, len(names))
		for _, name := range names {
			l := s.listeners[name]
			if s.listenerSecretsReady(nextBundle, l) {
				orderedListeners = append(orderedListeners, l)
			} else {
				diags = append(diags, xds.Diagnostic{
					Key:  xds.ListenerKey(name),
					Warn: "waiting for referenced TLS/CA secret before activating listener",
				})
			}
		}
	}

	if len(diags) > 0 {
		s.lastDiagnostics = append([]xds.Diagnostic(nil), diags...)
	} else {
		s.lastDiagnostics = nil
	}
	s.publishStatus(nextBundle)

	// --- Stage 3: Post-publish lifecycle actions ---
	for _, nc := range committedClusters {
		nc.StartBackground()
	}
	if listenersDirty && s.onListeners != nil {
		if err := s.onListeners(orderedListeners); err != nil {
			diags = append(diags, xds.Diagnostic{Key: "listeners", Error: err.Error()})
		}
	}
	if s.clusters != nil {
		for _, old := range clustersToRetire {
			s.clusters.Retire(old)
		}
		for _, name := range clusterNamesToRemove {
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

func applyCOW[V any](cur *cowmap.Map[V], upserts map[string]V, deletes []string, buckets int) *cowmap.Map[V] {
	if cur == nil {
		cur = cowmap.New[V](buckets)
	}
	return cur.Apply(upserts, deletes)
}

func (s *Store) listenerSecretsReady(b *bundle.RuntimeBundle, l config.Listener) bool {
	if s.secrets == nil {
		return true
	}
	hasSecret := func(name string, kind secret.Kind) bool {
		if b != nil && b.Secrets != nil {
			return b.HasSecret(name, kind)
		}
		return s.secrets.Has(name, kind)
	}
	checkTLS := func(t *config.DownstreamTLSConfig) bool {
		if t == nil {
			return true
		}
		if t.ServerCertificateSecret != "" && !hasSecret(t.ServerCertificateSecret, secret.KindTLSCertificate) {
			return false
		}
		if t.ValidationContextSecret != "" && !hasSecret(t.ValidationContextSecret, secret.KindValidationContext) {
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

func (s *Store) publishStatus(b *bundle.RuntimeBundle) {
	out := &Status{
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
	if b != nil && b.Secrets != nil && b.Secrets.Len() > 0 {
		out.Secrets = b.SnapshotRedactedSecrets()
	} else if s.secrets != nil {
		out.Secrets = s.secrets.SnapshotRedacted()
	}
	s.statusPtr.Store(out)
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

// Status returns an admin-facing snapshot of the Store without acquiring any lock.
func (s *Store) Status() Status {
	if st := s.statusPtr.Load(); st != nil {
		cp := *st
		return cp
	}
	return Status{}
}
