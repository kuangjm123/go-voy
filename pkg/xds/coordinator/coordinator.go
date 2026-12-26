// Package coordinator stages decoded CDS, RDS, SDS, ProviderPool, and
// FallbackPolicy resources, enforces cross-resource dependency checks, drives
// warming and last-known-good semantics, and atomically publishes updates into
// upstream.Manager, secret.Store, aigw.SnapshotStore, and router.ProviderHandle.
package coordinator

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"

	clusterv3 "github.com/envoyproxy/go-control-plane/envoy/config/cluster/v3"
	endpointv3 "github.com/envoyproxy/go-control-plane/envoy/config/endpoint/v3"
	listenerv3 "github.com/envoyproxy/go-control-plane/envoy/config/listener/v3"
	routev3 "github.com/envoyproxy/go-control-plane/envoy/config/route/v3"
	tlsv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/transport_sockets/tls/v3"
	"google.golang.org/protobuf/proto"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/aigw"
	"go-voy/pkg/config"
	"go-voy/pkg/routegroup"
	"go-voy/pkg/router"
	"go-voy/pkg/secret"
	"go-voy/pkg/upstream"
	"go-voy/pkg/xds"
	"go-voy/pkg/xds/ads"
	"go-voy/pkg/xds/decode"
)

// WarmingObserver is notified whenever a type's warming state changes.
type WarmingObserver func(typeURL xds.TypeURL, warming bool)

// SecretNamesObserver is notified whenever the set of referenced SDS secret
// names changes so the ADS client can update its dynamic SDS subscription.
type SecretNamesObserver func(names []string) error

// EndpointNamesObserver is notified whenever the set of referenced EDS
// service names changes so the ADS client can update its dynamic EDS subscription.
type EndpointNamesObserver func(names []string) error

// RouteNamesObserver is notified whenever the set of referenced RDS route
// config names changes (e.g. via LDS) so the ADS client can update RDS subscription.
type RouteNamesObserver func(names []string) error

// ListenerSecretRef identifies SDS secrets referenced by a static listener's
// downstream TLS configuration so ADS subscribes to and warms them.
type ListenerSecretRef struct {
	ListenerName            string
	ServerCertSecret        string
	ValidationContextSecret string
}

// Options configures a Coordinator.
type Options struct {
	Clusters        *upstream.Manager
	RouteHandles    map[string]*router.ProviderHandle
	Secrets         *secret.Store
	AIGW            *aigw.SnapshotStore
	Security        *aigw.SecurityPolicy
	ListenerSecrets []ListenerSecretRef
	OnWarming       WarmingObserver
	OnSecretNames   SecretNamesObserver
	OnEndpointNames EndpointNamesObserver
	OnRouteNames    RouteNamesObserver
	OnListeners     func([]config.Listener) error
}

// Status is the admin-facing view of coordinator state.
type Status struct {
	ActiveGeneration uint64                 `json:"active_generation"`
	WarmingReasons   map[string]string      `json:"warming_reasons,omitempty"`
	LastErrors       map[string]string      `json:"last_errors,omitempty"`
	StagedClusters   []string               `json:"staged_clusters,omitempty"`
	StagedListeners  []string               `json:"staged_listeners,omitempty"`
	StagedEndpoints  []string               `json:"staged_endpoints,omitempty"`
	StagedRoutes     []string               `json:"staged_routes,omitempty"`
	StagedSecrets    []secret.RedactedEntry `json:"staged_secrets,omitempty"`
	StagedPools      []string               `json:"staged_pools,omitempty"`
	StagedFallbacks  []string               `json:"staged_fallbacks,omitempty"`
	StagedGroups     []string               `json:"staged_route_groups,omitempty"`
}

// Coordinator implements ads.Applier for CDS, EDS, RDS, SDS, and AI resources.
type Coordinator struct {
	clusters        *upstream.Manager
	routeHandles    map[string]*router.ProviderHandle
	secrets         *secret.Store
	aigwStore       *aigw.SnapshotStore
	security        *aigw.SecurityPolicy
	onWarming       WarmingObserver
	onSecretNames   SecretNamesObserver
	onEndpointNames EndpointNamesObserver
	onRouteNames    RouteNamesObserver
	onListeners     func([]config.Listener) error

	mu               sync.RWMutex
	activeGeneration uint64
	ldsVersion       string
	cdsVersion       string
	edsVersion       string
	rdsVersion       string
	sdsVersion       string
	poolVersion      string
	fallbackVersion  string
	tmVersion        string
	vkVersion        string
	rlVersion        string
	quotaVersion     string
	routeGroupVer    string

	stagedClusters       []string
	stagedListeners      map[string]config.Listener
	stagedClusterConfigs map[string]config.Cluster
	stagedEndpoints      map[string]config.LoadAssignment
	stagedRoutes         map[string]*config.RouteConfig
	stagedPools          map[string]*aigw.ProviderPool
	stagedFallbacks      map[string]*aigw.FallbackPolicy
	stagedTeamMembers    map[string]*aigw.TeamMember
	stagedVirtualKeys    map[string]*aigw.VirtualKey // keyed by key_id
	stagedRateLimits     map[string]*aigw.RateLimitPolicy
	stagedQuotas         map[string]*aigw.QuotaPolicy
	stagedRouteGroups    map[string]*routegroup.Group
	listenerSecrets      []ListenerSecretRef
	lastSecretNames      []string
	lastEndpointNames    []string
	lastRouteNames       []string
	ldsPendingApply      bool

	warmingReasons map[xds.TypeURL]string
	lastErrors     map[xds.TypeURL]string
}

// New creates a Coordinator wired to the shared upstream.Manager and a map of
// route_config_name -> *router.ProviderHandle.
func New(clusters *upstream.Manager, routeHandles map[string]*router.ProviderHandle, onWarming WarmingObserver) *Coordinator {
	return NewWithOptions(Options{
		Clusters:     clusters,
		RouteHandles: routeHandles,
		OnWarming:    onWarming,
	})
}

// NewWithOptions creates a Coordinator with full M2 dependencies.
func NewWithOptions(opts Options) *Coordinator {
	handles := make(map[string]*router.ProviderHandle, len(opts.RouteHandles))
	for k, v := range opts.RouteHandles {
		handles[k] = v
	}
	return &Coordinator{
		clusters:             opts.Clusters,
		routeHandles:         handles,
		secrets:              opts.Secrets,
		aigwStore:            opts.AIGW,
		security:             opts.Security,
		onWarming:            opts.OnWarming,
		onSecretNames:        opts.OnSecretNames,
		onEndpointNames:      opts.OnEndpointNames,
		onRouteNames:         opts.OnRouteNames,
		onListeners:          opts.OnListeners,
		stagedListeners:      make(map[string]config.Listener),
		stagedClusterConfigs: make(map[string]config.Cluster),
		stagedEndpoints:      make(map[string]config.LoadAssignment),
		stagedRoutes:         make(map[string]*config.RouteConfig),
		stagedPools:          make(map[string]*aigw.ProviderPool),
		stagedFallbacks:      make(map[string]*aigw.FallbackPolicy),
		stagedTeamMembers:    make(map[string]*aigw.TeamMember),
		stagedVirtualKeys:    make(map[string]*aigw.VirtualKey),
		stagedRateLimits:     make(map[string]*aigw.RateLimitPolicy),
		stagedQuotas:         make(map[string]*aigw.QuotaPolicy),
		stagedRouteGroups:    make(map[string]*routegroup.Group),
		listenerSecrets:      append([]ListenerSecretRef(nil), opts.ListenerSecrets...),
		warmingReasons:       make(map[xds.TypeURL]string),
		lastErrors:           make(map[xds.TypeURL]string),
	}
}

// Factory implements ads.MessageFactory for M1/M2 xDS resources.
func Factory(typeURL xds.TypeURL) proto.Message {
	switch typeURL {
	case xds.ListenerType:
		return &listenerv3.Listener{}
	case xds.ClusterType:
		return &clusterv3.Cluster{}
	case xds.EndpointType:
		return &endpointv3.ClusterLoadAssignment{}
	case xds.RouteType:
		return &routev3.RouteConfiguration{}
	case xds.SecretType:
		return &tlsv3.Secret{}
	case xds.ProviderPoolType:
		return &aigwv1.ProviderPool{}
	case xds.FallbackPolicyType:
		return &aigwv1.FallbackPolicy{}
	case xds.TeamMemberType:
		return &aigwv1.TeamMemberConfig{}
	case xds.VirtualKeyType:
		return &aigwv1.VirtualKeyConfig{}
	case xds.RateLimitPolicyType:
		return &aigwv1.RateLimitPolicy{}
	case xds.QuotaPolicyType:
		return &aigwv1.QuotaPolicy{}
	case xds.RouteGroupType:
		return &aigwv1.RouteGroupConfig{}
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

// SetSecretNamesObserver attaches or replaces the dynamic SDS subscription callback.
func (c *Coordinator) SetSecretNamesObserver(fn SecretNamesObserver) {
	c.mu.Lock()
	c.onSecretNames = fn
	c.mu.Unlock()
}

// SetEndpointNamesObserver attaches or replaces the dynamic EDS subscription callback.
func (c *Coordinator) SetEndpointNamesObserver(fn EndpointNamesObserver) {
	c.mu.Lock()
	c.onEndpointNames = fn
	c.mu.Unlock()
}

// SyncListenerSecrets synchronizes initial SDS subscriptions and warming
// state for listener TLS secrets configured in bootstrap.
func (c *Coordinator) SyncListenerSecrets() {
	c.syncSecretNames()
	c.reconcile(nil)
}

// Apply implements ads.Applier. An error return causes ads.Client to send a
// NACK and leaves active runtime configuration untouched.
func (c *Coordinator) Apply(typeURL xds.TypeURL, version string, resources []ads.Resource) error {
	switch typeURL {
	case xds.ListenerType:
		return c.applyLDS(version, resources)
	case xds.ClusterType:
		return c.applyCDS(version, resources)
	case xds.EndpointType:
		return c.applyEDS(version, resources)
	case xds.RouteType:
		return c.applyRDS(version, resources)
	case xds.SecretType:
		return c.applySDS(version, resources)
	case xds.ProviderPoolType:
		return c.applyProviderPools(version, resources)
	case xds.FallbackPolicyType:
		return c.applyFallbackPolicies(version, resources)
	case xds.TeamMemberType:
		return c.applyTeamMembers(version, resources)
	case xds.VirtualKeyType:
		return c.applyVirtualKeys(version, resources)
	case xds.RateLimitPolicyType:
		return c.applyRateLimits(version, resources)
	case xds.QuotaPolicyType:
		return c.applyQuotas(version, resources)
	case xds.RouteGroupType:
		return c.applyRouteGroups(version, resources)
	default:
		return fmt.Errorf("coordinator: unsupported type %q", typeURL)
	}
}

func (c *Coordinator) applyLDS(version string, resources []ads.Resource) error {
	next := make(map[string]config.Listener, len(resources))
	ordered := make([]config.Listener, 0, len(resources))
	for _, res := range resources {
		lCfg, err := decode.Listener(res.Message)
		if err != nil {
			c.recordError(xds.ListenerType, err.Error())
			return err
		}
		lCfg.ApplyDefaults()
		next[lCfg.Name] = lCfg
		ordered = append(ordered, lCfg)
	}

	c.mu.Lock()
	c.ldsVersion = version
	c.stagedListeners = next
	delete(c.lastErrors, xds.ListenerType)
	onListeners := c.onListeners
	// Warming check: if any listener references a TLS/CA secret not yet in secret.Store, mark warming.
	warmingReason := c.ldsWarmingReasonLocked(ordered)
	if warmingReason != "" {
		c.ldsPendingApply = true
		c.warmingReasons[xds.ListenerType] = warmingReason
		onWarm := c.onWarming
		c.mu.Unlock()
		if onWarm != nil {
			onWarm(xds.ListenerType, true)
		}
		c.syncSecretNames()
		return nil
	}
	c.ldsPendingApply = false
	delete(c.warmingReasons, xds.ListenerType)
	c.activeGeneration++
	onWarm := c.onWarming
	c.mu.Unlock()

	if onWarm != nil {
		onWarm(xds.ListenerType, false)
	}
	if onListeners != nil {
		if err := onListeners(ordered); err != nil {
			c.recordError(xds.ListenerType, err.Error())
			return err
		}
	}
	c.syncSecretNames()
	c.syncRouteNames()
	c.reconcile(nil)
	return nil
}

func (c *Coordinator) ldsWarmingReasonLocked(listeners []config.Listener) string {
	if c.secrets == nil {
		return ""
	}
	for _, l := range listeners {
		if l.TLS != nil {
			if l.TLS.ServerCertificateSecret != "" && !c.secrets.Has(l.TLS.ServerCertificateSecret, secret.KindTLSCertificate) {
				return fmt.Sprintf("waiting for secret %q", l.TLS.ServerCertificateSecret)
			}
			if l.TLS.ValidationContextSecret != "" && !c.secrets.Has(l.TLS.ValidationContextSecret, secret.KindValidationContext) {
				return fmt.Sprintf("waiting for secret %q", l.TLS.ValidationContextSecret)
			}
		}
		for _, fc := range l.FilterChains {
			if fc.TLS != nil {
				if fc.TLS.ServerCertificateSecret != "" && !c.secrets.Has(fc.TLS.ServerCertificateSecret, secret.KindTLSCertificate) {
					return fmt.Sprintf("waiting for secret %q", fc.TLS.ServerCertificateSecret)
				}
				if fc.TLS.ValidationContextSecret != "" && !c.secrets.Has(fc.TLS.ValidationContextSecret, secret.KindValidationContext) {
					return fmt.Sprintf("waiting for secret %q", fc.TLS.ValidationContextSecret)
				}
			}
		}
	}
	return ""
}

func (c *Coordinator) applyPendingLDS() {
	c.mu.Lock()
	if !c.ldsPendingApply {
		c.mu.Unlock()
		return
	}
	names := make([]string, 0, len(c.stagedListeners))
	for name := range c.stagedListeners {
		names = append(names, name)
	}
	sort.Strings(names)
	ordered := make([]config.Listener, 0, len(names))
	for _, name := range names {
		ordered = append(ordered, c.stagedListeners[name])
	}
	if reason := c.ldsWarmingReasonLocked(ordered); reason != "" {
		c.warmingReasons[xds.ListenerType] = reason
		c.mu.Unlock()
		return
	}
	c.ldsPendingApply = false
	delete(c.warmingReasons, xds.ListenerType)
	c.activeGeneration++
	onListeners := c.onListeners
	onWarm := c.onWarming
	c.mu.Unlock()

	if onWarm != nil {
		onWarm(xds.ListenerType, false)
	}
	if onListeners != nil {
		if err := onListeners(ordered); err != nil {
			c.recordError(xds.ListenerType, err.Error())
			return
		}
	}
	c.syncRouteNames()
	c.reconcile(nil)
}

func (c *Coordinator) applyCDS(version string, resources []ads.Resource) error {
	decoded := make([]config.Cluster, 0, len(resources))
	byName := make(map[string]config.Cluster, len(resources))
	names := make([]string, 0, len(resources))
	for _, res := range resources {
		clusterCfg, err := decode.Cluster(res.Message)
		if err != nil {
			c.recordError(xds.ClusterType, err.Error())
			return err
		}
		if err := c.validateClusterSecurity(clusterCfg); err != nil {
			c.recordError(xds.ClusterType, err.Error())
			return err
		}
		decoded = append(decoded, clusterCfg)
		byName[clusterCfg.Name] = clusterCfg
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
	c.stagedClusterConfigs = byName
	delete(c.lastErrors, xds.ClusterType)
	c.activeGeneration++
	stagedEDSCopy := make(map[string]config.LoadAssignment, len(c.stagedEndpoints))
	for k, v := range c.stagedEndpoints {
		stagedEDSCopy[k] = v
	}
	c.mu.Unlock()

	for _, cfg := range decoded {
		if strings.EqualFold(cfg.Type, "EDS") {
			if la, ok := stagedEDSCopy[cfg.EDSServiceName]; ok {
				if cl := c.clusters.Get(cfg.Name); cl != nil {
					if err := cl.UpdateHosts(la); err != nil {
						c.recordError(xds.ClusterType, err.Error())
						return err
					}
				}
			}
		}
	}

	c.syncSecretNames()
	c.syncEndpointNames()
	c.reconcile(nil)
	c.applyPendingLDS()
	return nil
}

func (c *Coordinator) applyEDS(version string, resources []ads.Resource) error {
	next := make(map[string]config.LoadAssignment, len(resources))
	for _, res := range resources {
		la, err := decode.LoadAssignment(res.Message)
		if err != nil {
			c.recordError(xds.EndpointType, err.Error())
			return err
		}
		if err := c.validateLoadAssignmentSecurity(la); err != nil {
			c.recordError(xds.EndpointType, err.Error())
			return err
		}
		if _, dup := next[la.ClusterName]; dup {
			err := fmt.Errorf("eds: duplicate cluster_load_assignment %q", la.ClusterName)
			c.recordError(xds.EndpointType, err.Error())
			return err
		}
		next[la.ClusterName] = la
	}

	c.mu.RLock()
	var targets []struct {
		cluster *upstream.Cluster
		la      config.LoadAssignment
	}
	for name, cfg := range c.stagedClusterConfigs {
		if !strings.EqualFold(cfg.Type, "EDS") {
			continue
		}
		if la, ok := next[cfg.EDSServiceName]; ok {
			if cl := c.clusters.Get(name); cl != nil {
				targets = append(targets, struct {
					cluster *upstream.Cluster
					la      config.LoadAssignment
				}{cluster: cl, la: la})
			}
		}
	}
	c.mu.RUnlock()

	for _, target := range targets {
		if err := target.cluster.UpdateHosts(target.la); err != nil {
			c.recordError(xds.EndpointType, err.Error())
			return err
		}
	}

	c.mu.Lock()
	c.edsVersion = version
	c.stagedEndpoints = next
	delete(c.lastErrors, xds.EndpointType)
	c.activeGeneration++
	c.mu.Unlock()

	c.reconcile(nil)
	c.applyPendingLDS()
	return nil
}

func (c *Coordinator) applySDS(version string, resources []ads.Resource) error {
	if c.secrets == nil {
		err := fmt.Errorf("coordinator: secret store is not configured")
		c.recordError(xds.SecretType, err.Error())
		return err
	}
	entries := make([]secret.Entry, 0, len(resources))
	for _, res := range resources {
		entry, err := decode.Secret(res.Message)
		if err != nil {
			c.recordError(xds.SecretType, err.Error())
			return err
		}
		entries = append(entries, entry)
	}
	if err := c.secrets.Sync(version, entries); err != nil {
		c.recordError(xds.SecretType, err.Error())
		return err
	}

	c.mu.Lock()
	c.sdsVersion = version
	delete(c.lastErrors, xds.SecretType)
	c.activeGeneration++
	c.mu.Unlock()

	c.reconcile(nil)
	c.applyPendingLDS()
	return nil
}

func (c *Coordinator) applyProviderPools(version string, resources []ads.Resource) error {
	pools := make(map[string]*aigw.ProviderPool, len(resources))
	for _, res := range resources {
		pool, err := decode.ProviderPool(res.Message)
		if err != nil {
			c.recordError(xds.ProviderPoolType, err.Error())
			return err
		}
		pools[pool.Name] = pool
	}

	c.mu.Lock()
	c.poolVersion = version
	c.stagedPools = pools
	delete(c.lastErrors, xds.ProviderPoolType)
	c.mu.Unlock()

	c.syncSecretNames()
	c.reconcile(nil)
	c.applyPendingLDS()
	return nil
}

func (c *Coordinator) applyFallbackPolicies(version string, resources []ads.Resource) error {
	fallbacks := make(map[string]*aigw.FallbackPolicy, len(resources))
	for _, res := range resources {
		fb, err := decode.FallbackPolicy(res.Message)
		if err != nil {
			c.recordError(xds.FallbackPolicyType, err.Error())
			return err
		}
		if c.security != nil {
			if c.security.MaxFallbackAttempts > 0 && fb.MaxAttempts > c.security.MaxFallbackAttempts {
				err := fmt.Errorf("fallback %q max_attempts %d exceeds security ceiling %d", fb.Name, fb.MaxAttempts, c.security.MaxFallbackAttempts)
				c.recordError(xds.FallbackPolicyType, err.Error())
				return err
			}
			if c.security.MaxRetryAfter > 0 && fb.MaxRetryAfter > c.security.MaxRetryAfter {
				err := fmt.Errorf("fallback %q max_retry_after %s exceeds security ceiling %s", fb.Name, fb.MaxRetryAfter, c.security.MaxRetryAfter)
				c.recordError(xds.FallbackPolicyType, err.Error())
				return err
			}
		}
		fallbacks[fb.Name] = fb
	}

	c.mu.Lock()
	c.fallbackVersion = version
	c.stagedFallbacks = fallbacks
	delete(c.lastErrors, xds.FallbackPolicyType)
	c.mu.Unlock()

	c.reconcile(nil)
	c.applyPendingLDS()
	return nil
}

func (c *Coordinator) applyTeamMembers(version string, resources []ads.Resource) error {
	members := make(map[string]*aigw.TeamMember, len(resources))
	for _, res := range resources {
		tm, err := decode.TeamMemberConfig(res.Message)
		if err != nil {
			c.recordError(xds.TeamMemberType, err.Error())
			return err
		}
		members[tm.Name] = tm
	}
	c.mu.Lock()
	c.tmVersion = version
	c.stagedTeamMembers = members
	delete(c.lastErrors, xds.TeamMemberType)
	c.activeGeneration++
	c.mu.Unlock()

	c.reconcile(nil)
	c.applyPendingLDS()
	return nil
}

func (c *Coordinator) applyVirtualKeys(version string, resources []ads.Resource) error {
	keys := make(map[string]*aigw.VirtualKey, len(resources))
	for _, res := range resources {
		vk, err := decode.VirtualKeyConfig(res.Message)
		if err != nil {
			c.recordError(xds.VirtualKeyType, err.Error())
			return err
		}
		keys[vk.KeyID] = vk
	}
	c.mu.Lock()
	c.vkVersion = version
	c.stagedVirtualKeys = keys
	delete(c.lastErrors, xds.VirtualKeyType)
	c.activeGeneration++
	c.mu.Unlock()

	c.syncSecretNames()
	c.reconcile(nil)
	c.applyPendingLDS()
	return nil
}

func (c *Coordinator) applyRateLimits(version string, resources []ads.Resource) error {
	limits := make(map[string]*aigw.RateLimitPolicy, len(resources))
	for _, res := range resources {
		rl, err := decode.RateLimitPolicy(res.Message)
		if err != nil {
			c.recordError(xds.RateLimitPolicyType, err.Error())
			return err
		}
		limits[rl.Name] = rl
	}
	c.mu.Lock()
	c.rlVersion = version
	c.stagedRateLimits = limits
	delete(c.lastErrors, xds.RateLimitPolicyType)
	c.mu.Unlock()

	c.reconcile(nil)
	c.applyPendingLDS()
	return nil
}

func (c *Coordinator) applyQuotas(version string, resources []ads.Resource) error {
	quotas := make(map[string]*aigw.QuotaPolicy, len(resources))
	for _, res := range resources {
		q, err := decode.QuotaPolicy(res.Message)
		if err != nil {
			c.recordError(xds.QuotaPolicyType, err.Error())
			return err
		}
		quotas[q.Name] = q
	}
	c.mu.Lock()
	c.quotaVersion = version
	c.stagedQuotas = quotas
	delete(c.lastErrors, xds.QuotaPolicyType)
	c.mu.Unlock()

	c.reconcile(nil)
	c.applyPendingLDS()
	return nil
}

func (c *Coordinator) applyRouteGroups(version string, resources []ads.Resource) error {
	groups := make(map[string]*routegroup.Group, len(resources))
	byID := make(map[string]*routegroup.Group, len(resources))
	for _, res := range resources {
		name, g, err := decode.RouteGroupConfig(res.Message)
		if err != nil {
			c.recordError(xds.RouteGroupType, err.Error())
			return err
		}
		groups[name] = g
		byID[g.ID] = g
	}
	if err := routegroup.ValidateDAG(byID); err != nil {
		c.recordError(xds.RouteGroupType, err.Error())
		return err
	}
	c.mu.Lock()
	c.routeGroupVer = version
	c.stagedRouteGroups = groups
	delete(c.lastErrors, xds.RouteGroupType)
	c.mu.Unlock()

	c.reconcile(nil)
	c.applyPendingLDS()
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

	c.reconcile(compiled)
	return nil
}

func (c *Coordinator) syncSecretNames() {
	c.mu.Lock()
	obs := c.onSecretNames
	if obs == nil {
		c.mu.Unlock()
		return
	}
	set := make(map[string]struct{})
	for _, clusterCfg := range c.stagedClusterConfigs {
		if clusterCfg.TLS != nil {
			if clusterCfg.TLS.ValidationContextSecret != "" {
				set[clusterCfg.TLS.ValidationContextSecret] = struct{}{}
			}
			if clusterCfg.TLS.ClientCertificateSecret != "" {
				set[clusterCfg.TLS.ClientCertificateSecret] = struct{}{}
			}
		}
	}
	for _, pool := range c.stagedPools {
		for _, t := range pool.Targets {
			if t.CredentialSecret != "" {
				set[t.CredentialSecret] = struct{}{}
			}
		}
	}
	for _, vk := range c.stagedVirtualKeys {
		if vk.Verifier.SecretName != "" {
			set[vk.Verifier.SecretName] = struct{}{}
		}
	}
	for _, ref := range c.listenerSecrets {
		if ref.ServerCertSecret != "" {
			set[ref.ServerCertSecret] = struct{}{}
		}
		if ref.ValidationContextSecret != "" {
			set[ref.ValidationContextSecret] = struct{}{}
		}
	}
	for _, l := range c.stagedListeners {
		if l.TLS != nil {
			if l.TLS.ServerCertificateSecret != "" {
				set[l.TLS.ServerCertificateSecret] = struct{}{}
			}
			if l.TLS.ValidationContextSecret != "" {
				set[l.TLS.ValidationContextSecret] = struct{}{}
			}
		}
		for _, fc := range l.FilterChains {
			if fc.TLS != nil {
				if fc.TLS.ServerCertificateSecret != "" {
					set[fc.TLS.ServerCertificateSecret] = struct{}{}
				}
				if fc.TLS.ValidationContextSecret != "" {
					set[fc.TLS.ValidationContextSecret] = struct{}{}
				}
			}
		}
	}
	names := make([]string, 0, len(set))
	for name := range set {
		names = append(names, name)
	}
	sort.Strings(names)
	if slices.Equal(names, c.lastSecretNames) {
		c.mu.Unlock()
		return
	}
	c.lastSecretNames = names
	c.mu.Unlock()

	_ = obs(names)
}

func (c *Coordinator) syncEndpointNames() {
	c.mu.Lock()
	obs := c.onEndpointNames
	if obs == nil {
		c.mu.Unlock()
		return
	}
	set := make(map[string]struct{})
	for _, cfg := range c.stagedClusterConfigs {
		if strings.EqualFold(cfg.Type, "EDS") && cfg.EDSServiceName != "" {
			set[cfg.EDSServiceName] = struct{}{}
		}
	}
	names := make([]string, 0, len(set))
	for name := range set {
		names = append(names, name)
	}
	sort.Strings(names)
	if slices.Equal(names, c.lastEndpointNames) {
		c.mu.Unlock()
		return
	}
	c.lastEndpointNames = names
	c.mu.Unlock()

	_ = obs(names)
}

// SetRouteNamesObserver registers a callback notified when dynamic LDS
// listeners introduce or change RDS route_config_name subscriptions.
func (c *Coordinator) SetRouteNamesObserver(obs RouteNamesObserver) {
	c.mu.Lock()
	c.onRouteNames = obs
	c.mu.Unlock()
}

// EnsureRouteHandle returns an existing ProviderHandle for routeName or creates
// and registers one thread-safely so LDS-created listeners can bind to RDS.
func (c *Coordinator) EnsureRouteHandle(routeName string) *router.ProviderHandle {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.routeHandles == nil {
		c.routeHandles = make(map[string]*router.ProviderHandle)
	}
	if h, ok := c.routeHandles[routeName]; ok {
		return h
	}
	h := router.NewProviderHandle(nil)
	c.routeHandles[routeName] = h
	return h
}

func (c *Coordinator) syncRouteNames() {
	c.mu.Lock()
	obs := c.onRouteNames
	if obs == nil {
		c.mu.Unlock()
		return
	}
	names := make([]string, 0, len(c.routeHandles))
	for name := range c.routeHandles {
		names = append(names, name)
	}
	sort.Strings(names)
	if slices.Equal(names, c.lastRouteNames) {
		c.mu.Unlock()
		return
	}
	c.lastRouteNames = names
	c.mu.Unlock()

	_ = obs(names)
}

func (c *Coordinator) reconcile(precompiled map[string]*router.Provider) {
	c.mu.Lock()

	// 1. Evaluate CDS TLS secret readiness and EDS endpoint readiness.
	var cdsProblems []string
	var edsProblems []string
	for _, name := range c.stagedClusters {
		cfg := c.stagedClusterConfigs[name]
		if strings.EqualFold(cfg.Type, "EDS") {
			if _, ok := c.stagedEndpoints[cfg.EDSServiceName]; !ok {
				edsProblems = append(edsProblems, fmt.Sprintf("cluster %q waiting for EDS %q", name, cfg.EDSServiceName))
			}
		}
		if cfg.TLS == nil {
			continue
		}
		if s := cfg.TLS.ValidationContextSecret; s != "" {
			if c.secrets == nil || !c.secrets.Has(s, secret.KindValidationContext) {
				cdsProblems = append(cdsProblems, fmt.Sprintf("cluster %q waiting for validation_context secret %q", name, s))
			}
		}
		if s := cfg.TLS.ClientCertificateSecret; s != "" {
			if c.secrets == nil || !c.secrets.Has(s, secret.KindTLSCertificate) {
				cdsProblems = append(cdsProblems, fmt.Sprintf("cluster %q waiting for tls_certificate secret %q", name, s))
			}
		}
	}
	c.setWarmingReasonLocked(xds.ClusterType, cdsProblems)
	c.setWarmingReasonLocked(xds.EndpointType, edsProblems)

	var listenerSecretProblems []string
	for _, ref := range c.listenerSecrets {
		if ref.ServerCertSecret != "" {
			if c.secrets == nil || !c.secrets.Has(ref.ServerCertSecret, secret.KindTLSCertificate) {
				listenerSecretProblems = append(listenerSecretProblems,
					fmt.Sprintf("listener %q waiting for tls_certificate secret %q", ref.ListenerName, ref.ServerCertSecret))
			}
		}
		if ref.ValidationContextSecret != "" {
			if c.secrets == nil || !c.secrets.Has(ref.ValidationContextSecret, secret.KindValidationContext) {
				listenerSecretProblems = append(listenerSecretProblems,
					fmt.Sprintf("listener %q waiting for validation_context secret %q", ref.ListenerName, ref.ValidationContextSecret))
			}
		}
	}
	c.setWarmingReasonLocked(xds.SecretType, listenerSecretProblems)

	// 2. Evaluate ProviderPool readiness (clusters + generic secrets).
	poolReady := make(map[string]bool, len(c.stagedPools))
	var poolProblems []string
	poolNames := make([]string, 0, len(c.stagedPools))
	for name := range c.stagedPools {
		poolNames = append(poolNames, name)
	}
	sort.Strings(poolNames)
	for _, name := range poolNames {
		pool := c.stagedPools[name]
		var probs []string
		for _, t := range pool.Targets {
			if c.clusters.Get(t.Cluster) == nil {
				probs = append(probs, fmt.Sprintf("pool %q target %q waiting for cluster %q", name, t.Name, t.Cluster))
			} else if cfg, ok := c.stagedClusterConfigs[t.Cluster]; ok && strings.EqualFold(cfg.Type, "EDS") {
				if _, hasEDS := c.stagedEndpoints[cfg.EDSServiceName]; !hasEDS {
					probs = append(probs, fmt.Sprintf("pool %q target %q waiting for EDS %q", name, t.Name, cfg.EDSServiceName))
				}
			}
			if c.secrets == nil || !c.secrets.Has(t.CredentialSecret, secret.KindGeneric) {
				probs = append(probs, fmt.Sprintf("pool %q target %q waiting for generic secret %q", name, t.Name, t.CredentialSecret))
			}
		}
		if len(probs) == 0 {
			poolReady[name] = true
		} else {
			poolProblems = append(poolProblems, probs...)
		}
	}
	c.setWarmingReasonLocked(xds.ProviderPoolType, poolProblems)

	// 3. Evaluate FallbackPolicy readiness (referenced pools & targets).
	fallbackReady := make(map[string]bool, len(c.stagedFallbacks))
	var fallbackProblems []string
	fbNames := make([]string, 0, len(c.stagedFallbacks))
	for name := range c.stagedFallbacks {
		fbNames = append(fbNames, name)
	}
	sort.Strings(fbNames)
	for _, name := range fbNames {
		fb := c.stagedFallbacks[name]
		var probs []string
		for _, ref := range fb.TargetRefs {
			poolName, targetName := parseTargetRef(ref)
			pool, ok := c.stagedPools[poolName]
			if !ok {
				probs = append(probs, fmt.Sprintf("fallback %q waiting for %q", name, poolName))
				continue
			}
			if !poolReady[poolName] {
				probs = append(probs, fmt.Sprintf("fallback %q waiting for pool %q dependencies", name, poolName))
			}
			if targetName != "" && !poolHasTarget(pool, targetName) {
				probs = append(probs, fmt.Sprintf("fallback %q waiting for target %q in %q", name, targetName, poolName))
			}
		}
		if len(probs) == 0 {
			fallbackReady[name] = true
		} else {
			fallbackProblems = append(fallbackProblems, probs...)
		}
	}
	c.setWarmingReasonLocked(xds.FallbackPolicyType, fallbackProblems)

	// 4. Evaluate VirtualKey dependencies (TeamMember, HMAC secret, RateLimit, Quota).
	var vkProblems []string
	vkIDs := make([]string, 0, len(c.stagedVirtualKeys))
	for id := range c.stagedVirtualKeys {
		vkIDs = append(vkIDs, id)
	}
	sort.Strings(vkIDs)
	for _, id := range vkIDs {
		vk := c.stagedVirtualKeys[id]
		tmKey := "tm/" + vk.TeamID + "/" + vk.MemberID
		if _, ok := c.stagedTeamMembers[tmKey]; !ok {
			vkProblems = append(vkProblems, fmt.Sprintf("virtual_key %q waiting for team_member %q", vk.KeyID, tmKey))
		}
		if c.secrets == nil || !c.secrets.Has(vk.Verifier.SecretName, secret.KindGeneric) {
			vkProblems = append(vkProblems, fmt.Sprintf("virtual_key %q waiting for generic secret %q", vk.KeyID, vk.Verifier.SecretName))
		}
		if vk.RateLimitPolicy != "" {
			if _, ok := c.stagedRateLimits[vk.RateLimitPolicy]; !ok {
				vkProblems = append(vkProblems, fmt.Sprintf("virtual_key %q waiting for rate_limit %q", vk.KeyID, vk.RateLimitPolicy))
			}
		}
		if vk.QuotaPolicy != "" {
			if _, ok := c.stagedQuotas[vk.QuotaPolicy]; !ok {
				vkProblems = append(vkProblems, fmt.Sprintf("virtual_key %q waiting for quota %q", vk.KeyID, vk.QuotaPolicy))
			}
		}
	}
	c.setWarmingReasonLocked(xds.VirtualKeyType, vkProblems)

	// 5. Publish immutable RuntimeSnapshot when AI resources are consistent.
	aigwReady := len(poolProblems) == 0 && len(fallbackProblems) == 0 && len(cdsProblems) == 0 && len(vkProblems) == 0
	hasAIContent := len(c.stagedPools) > 0 || len(c.stagedFallbacks) > 0 ||
		len(c.stagedVirtualKeys) > 0 || len(c.stagedTeamMembers) > 0 ||
		len(c.stagedRateLimits) > 0 || len(c.stagedQuotas) > 0
	if c.aigwStore != nil && aigwReady && hasAIContent {
		c.activeGeneration++
		c.aigwStore.Swap(c.buildAIGWSnapshotLocked())
	}

	// 5. Evaluate RDS routes and swap RouteHandles atomically after AIGW snapshot.
	var routeProblems []string
	if len(c.routeHandles) > 0 {
		routeNames := make([]string, 0, len(c.routeHandles))
		for name := range c.routeHandles {
			routeNames = append(routeNames, name)
		}
		sort.Strings(routeNames)

		swappedAny := false
		for _, name := range routeNames {
			handle := c.routeHandles[name]
			rc, ok := c.stagedRoutes[name]
			if !ok {
				routeProblems = append(routeProblems, fmt.Sprintf("route_config %q not yet received", name))
				continue
			}
			if missing := c.missingDependenciesLocked(rc, poolReady, fallbackReady); len(missing) > 0 {
				routeProblems = append(routeProblems,
					fmt.Sprintf("route_config %q waiting for: %s", name, strings.Join(missing, ", ")))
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
					routeProblems = append(routeProblems, fmt.Sprintf("route_config %q compile: %v", name, err))
					continue
				}
			}
			handle.Swap(provider)
			swappedAny = true
		}
		if swappedAny {
			c.activeGeneration++
		}
	}
	c.setWarmingReasonLocked(xds.RouteType, routeProblems)

	obs := c.onWarming
	warmingStates := map[xds.TypeURL]bool{
		xds.SecretType:         len(c.warmingReasons[xds.SecretType]) > 0,
		xds.ClusterType:        len(cdsProblems) > 0,
		xds.EndpointType:       len(edsProblems) > 0,
		xds.ProviderPoolType:   len(poolProblems) > 0,
		xds.FallbackPolicyType: len(fallbackProblems) > 0,
		xds.VirtualKeyType:     len(vkProblems) > 0,
		xds.RouteType:          len(routeProblems) > 0,
	}
	c.mu.Unlock()

	if obs != nil {
		for typeURL, w := range warmingStates {
			obs(typeURL, w)
		}
	}
}

func (c *Coordinator) setWarmingReasonLocked(typeURL xds.TypeURL, problems []string) {
	if len(problems) > 0 {
		c.warmingReasons[typeURL] = strings.Join(problems, "; ")
	} else {
		delete(c.warmingReasons, typeURL)
	}
}

func (c *Coordinator) buildAIGWSnapshotLocked() *aigw.RuntimeSnapshot {
	pools := make(map[string]*aigw.ProviderPool, len(c.stagedPools))
	for k, v := range c.stagedPools {
		cp := *v
		cp.Targets = append([]aigw.ProviderTarget(nil), v.Targets...)
		pools[k] = &cp
	}
	fallbacks := make(map[string]*aigw.FallbackPolicy, len(c.stagedFallbacks))
	for k, v := range c.stagedFallbacks {
		cp := *v
		cp.Triggers = append([]aigw.FallbackTrigger(nil), v.Triggers...)
		cp.TargetRefs = append([]string(nil), v.TargetRefs...)
		fallbacks[k] = &cp
	}
	providerClusters := make(map[string]aigw.ProviderClusterInfo)
	for name, cfg := range c.stagedClusterConfigs {
		if cfg.Provider != nil {
			providerClusters[name] = aigw.ProviderClusterInfo{
				Cluster:           name,
				Provider:          cfg.Provider.Provider,
				BaseURL:           cfg.Provider.BaseURL,
				APIStyle:          cfg.Provider.APIStyle,
				SupportsStreaming: cfg.Provider.SupportsStreaming,
			}
		}
	}
	teamMembers := make(map[string]*aigw.TeamMember, len(c.stagedTeamMembers))
	for k, v := range c.stagedTeamMembers {
		cp := *v
		teamMembers[k] = &cp
	}
	virtualKeys := make(map[string]*aigw.VirtualKey, len(c.stagedVirtualKeys))
	for k, v := range c.stagedVirtualKeys {
		cp := *v
		cp.AllowedModels = append([]string(nil), v.AllowedModels...)
		cp.AllowedRoutes = append([]string(nil), v.AllowedRoutes...)
		cp.Verifier.Digest = append([]byte(nil), v.Verifier.Digest...)
		virtualKeys[k] = &cp
	}
	rateLimits := make(map[string]*aigw.RateLimitPolicy, len(c.stagedRateLimits))
	for k, v := range c.stagedRateLimits {
		cp := *v
		rateLimits[k] = &cp
	}
	quotas := make(map[string]*aigw.QuotaPolicy, len(c.stagedQuotas))
	for k, v := range c.stagedQuotas {
		cp := *v
		quotas[k] = &cp
	}
	routeGroups := make(map[string]*routegroup.Group, len(c.stagedRouteGroups))
	for k, v := range c.stagedRouteGroups {
		cp := v.Clone()
		routeGroups[k] = &cp
	}
	return &aigw.RuntimeSnapshot{
		Generation:       c.activeGeneration,
		TeamMembers:      teamMembers,
		VirtualKeys:      virtualKeys,
		Pools:            pools,
		Fallbacks:        fallbacks,
		RateLimits:       rateLimits,
		Quotas:           quotas,
		RouteGroups:      routeGroups,
		ProviderClusters: providerClusters,
	}
}

func (c *Coordinator) missingDependenciesLocked(rc *config.RouteConfig, poolReady, fallbackReady map[string]bool) []string {
	seen := make(map[string]struct{})
	var missing []string
	addMissing := func(dep string) {
		if _, ok := seen[dep]; ok {
			return
		}
		seen[dep] = struct{}{}
		missing = append(missing, dep)
	}
	for _, vh := range rc.VirtualHosts {
		for _, r := range vh.Routes {
			if r.Route.AI == nil {
				name := r.Route.Cluster
				if c.clusters.Get(name) == nil {
					addMissing(name)
					continue
				}
				if cfg, ok := c.stagedClusterConfigs[name]; ok && strings.EqualFold(cfg.Type, "EDS") {
					if _, hasEDS := c.stagedEndpoints[cfg.EDSServiceName]; !hasEDS {
						addMissing("eds:" + cfg.EDSServiceName)
					}
				}
				continue
			}
			if c.aigwStore == nil {
				addMissing("aigw_snapshot_store")
				continue
			}
			if p := r.Route.AI.ProviderPool; p != "" && !poolReady[p] {
				addMissing(p)
			}
			for _, mr := range r.Route.AI.ModelRoutes {
				if mr.ProviderPool != "" && !poolReady[mr.ProviderPool] {
					addMissing(mr.ProviderPool)
				}
			}
			if fb := r.Route.AI.FallbackPolicy; fb != "" && !fallbackReady[fb] {
				addMissing(fb)
			}
			if rl := r.Route.AI.RateLimitPolicy; rl != "" {
				if _, ok := c.stagedRateLimits[rl]; !ok {
					addMissing(rl)
				}
			}
			if q := r.Route.AI.QuotaPolicy; q != "" {
				if _, ok := c.stagedQuotas[q]; !ok {
					addMissing(q)
				}
			}
		}
	}
	sort.Strings(missing)
	return missing
}

func parseTargetRef(ref string) (poolName, targetName string) {
	rest := strings.TrimPrefix(ref, "pool/")
	parts := strings.Split(rest, "/")
	if len(parts) == 3 && parts[1] == "target" {
		return "pool/" + parts[0], parts[2]
	}
	return ref, ""
}

func poolHasTarget(pool *aigw.ProviderPool, targetName string) bool {
	for _, t := range pool.Targets {
		if t.Name == targetName {
			return true
		}
	}
	return false
}

func (c *Coordinator) validateClusterSecurity(cfg config.Cluster) error {
	if c.security == nil {
		return nil
	}
	if cfg.Provider != nil {
		if err := c.security.BaseURL.Validate(cfg.Provider.BaseURL); err != nil {
			return fmt.Errorf("cds cluster %q: %w", cfg.Name, err)
		}
	}
	if c.security.BaseURL.BlockPrivateIPs {
		if err := c.validateLoadAssignmentSecurity(cfg.LoadAssignment); err != nil {
			return fmt.Errorf("cds cluster %q: %w", cfg.Name, err)
		}
	}
	return nil
}

func (c *Coordinator) validateLoadAssignmentSecurity(la config.LoadAssignment) error {
	if c.security == nil || !c.security.BaseURL.BlockPrivateIPs {
		return nil
	}
	for _, loc := range la.Endpoints {
		for _, ep := range loc.LBEndpoints {
			if err := aigw.ValidateEndpointHost(ep.Endpoint.Address.SocketAddress.Address, true); err != nil {
				return fmt.Errorf("endpoint %q: %w", ep.Endpoint.Address.SocketAddress.Address, err)
			}
		}
	}
	return nil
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
	if len(c.stagedListeners) > 0 {
		out.StagedListeners = make([]string, 0, len(c.stagedListeners))
		for k := range c.stagedListeners {
			out.StagedListeners = append(out.StagedListeners, k)
		}
		sort.Strings(out.StagedListeners)
	}
	if len(c.stagedEndpoints) > 0 {
		out.StagedEndpoints = make([]string, 0, len(c.stagedEndpoints))
		for k := range c.stagedEndpoints {
			out.StagedEndpoints = append(out.StagedEndpoints, k)
		}
		sort.Strings(out.StagedEndpoints)
	}
	if c.secrets != nil {
		out.StagedSecrets = c.secrets.SnapshotRedacted()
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
	if len(c.stagedPools) > 0 {
		out.StagedPools = make([]string, 0, len(c.stagedPools))
		for k := range c.stagedPools {
			out.StagedPools = append(out.StagedPools, k)
		}
		sort.Strings(out.StagedPools)
	}
	if len(c.stagedFallbacks) > 0 {
		out.StagedFallbacks = make([]string, 0, len(c.stagedFallbacks))
		for k := range c.stagedFallbacks {
			out.StagedFallbacks = append(out.StagedFallbacks, k)
		}
		sort.Strings(out.StagedFallbacks)
	}
	if len(c.stagedRouteGroups) > 0 {
		out.StagedGroups = make([]string, 0, len(c.stagedRouteGroups))
		for k := range c.stagedRouteGroups {
			out.StagedGroups = append(out.StagedGroups, k)
		}
		sort.Strings(out.StagedGroups)
	}
	return out
}
