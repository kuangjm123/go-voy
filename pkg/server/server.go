// Package server wires configuration into the data plane components and owns
// the process lifecycle. It maps to source/server/instance_impl plus the
// bootstrap portion of source/server/configuration_impl.
package server

import (
	"context"
	"fmt"
	"log"
	nethttp "net/http"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	"go-voy/pkg/accesslog"
	"go-voy/pkg/admin"
	"go-voy/pkg/config"
	aigwfilter "go-voy/pkg/filter/http/aigw"
	qfilter "go-voy/pkg/filter/network/tcpproxy"
	"go-voy/pkg/h2"
	"go-voy/pkg/hcm"
	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/istio"
	"go-voy/pkg/listener"
	"go-voy/pkg/network"
	"go-voy/pkg/router"
	"go-voy/pkg/stats"
	"go-voy/pkg/upstream"
	"go-voy/pkg/xds/coordinator"
)

// Version is reported by the admin server.
const Version = "0.1.0"

// Option customizes server construction (used for testing/embedding).
type Option func(*options)

type options struct {
	adsDialOptions    []grpc.DialOption
	reportDialOptions []grpc.DialOption
}

// WithADSDialOptions injects additional gRPC dial options into the ADS client
// (for example, a bufconn dialer in tests).
func WithADSDialOptions(dialOpts ...grpc.DialOption) Option {
	return func(o *options) {
		o.adsDialOptions = append(o.adsDialOptions, dialOpts...)
	}
}

// WithReportDialOptions injects additional gRPC dial options into the Usage
// and Billing reporters (for example, a bufconn dialer in tests).
func WithReportDialOptions(dialOpts ...grpc.DialOption) Option {
	return func(o *options) {
		o.reportDialOptions = append(o.reportDialOptions, dialOpts...)
	}
}

// Server is the composed data plane.
type Server struct {
	cfg       *config.Bootstrap
	registry  *stats.Registry
	runtime   *GatewayRuntime
	clusters  *upstream.Manager // 负责整个进程里「后端服务器组」的登记、查找和生命周期
	listeners *listener.Manager
	istio     *istio.Module
	admin     *admin.Server
	startTime        time.Time
	draining         atomic.Bool
	dynMu            sync.Mutex
	staticListeners  map[string]struct{}
	dynamicListeners map[string]struct{}
}

// New builds clusters, listeners, optional ADS/xDS module and the admin server.
// Listener sockets are bound here so configuration errors fail fast.
func New(cfg *config.Bootstrap, opts ...Option) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	var o options
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}

	s := &Server{
		cfg:              cfg,
		registry:         stats.NewRegistry(),
		startTime:        time.Now(),
		staticListeners:  make(map[string]struct{}),
		dynamicListeners: make(map[string]struct{}),
	}
	rt, err := newGatewayRuntime(cfg, s.registry, o.reportDialOptions)
	if err != nil {
		return nil, err
	}
	s.runtime = rt
	s.clusters = upstream.NewManager(s.registry.Scope("")) //scope是隔离域，前缀为空说明是根隔离域
	s.clusters.SetSecretStore(s.runtime.Secrets)
	if s.runtime.Security != nil && s.runtime.Security.BaseURL.BlockPrivateIPs {
		s.clusters.SetBlockPrivateIPs(true)
	}
	for i, clusterCfg := range cfg.StaticResources.Clusters {
		if err := s.clusters.AddStatic(clusterCfg); err != nil {
			s.clusters.Close()
			_ = s.runtime.Close(context.Background())
			return nil, fmt.Errorf("static_resources.clusters[%d]: %w", i, err)
		}
	}

	routeHandles := make(map[string]*router.ProviderHandle)
	s.listeners = listener.NewManager(s.registry)
	for i, listenerCfg := range cfg.StaticResources.Listeners { // 实例化yaml里的每个listener
		runtimeCfg, err := buildListenerConfig(listenerCfg, s.clusters, s.registry, s.runtime, cfg.Istio.ADS != nil, routeHandles)
		if err != nil {
			s.clusters.Close()
			s.listeners.Close()
			_ = s.runtime.Close(context.Background())
			return nil, fmt.Errorf("static_resources.listeners[%d]: %w", i, err)
		}
		if err := s.listeners.AddOrUpdate(runtimeCfg); err != nil {
			s.clusters.Close()
			s.listeners.Close()
			_ = s.runtime.Close(context.Background())
			return nil, err
		}
		s.staticListeners[listenerCfg.Name] = struct{}{}
	}

	var listenerSecrets []coordinator.ListenerSecretRef
	for _, lc := range cfg.StaticResources.Listeners {
		if lc.TLS != nil && lc.TLS.Enabled && (lc.TLS.ServerCertificateSecret != "" || lc.TLS.ValidationContextSecret != "") {
			listenerSecrets = append(listenerSecrets, coordinator.ListenerSecretRef{
				ListenerName:            lc.Name,
				ServerCertSecret:        lc.TLS.ServerCertificateSecret,
				ValidationContextSecret: lc.TLS.ValidationContextSecret,
			})
		}
	}

	if cfg.Istio.ADS != nil {
		enableLDS := cfg.Istio.ADS.EnableLDS || len(cfg.StaticResources.Listeners) == 0
		mod, err := istio.New(istio.Options{
			Node:            cfg.Node,
			ADS:             cfg.Istio.ADS,
			Clusters:        s.clusters,
			RouteHandles:    routeHandles,
			Secrets:         s.runtime.Secrets,
			AIGW:            s.runtime.Snapshots,
			Security:        s.runtime.Security,
			ListenerSecrets: listenerSecrets,
			EnableLDS:       enableLDS,
			OnListeners: func(listeners []config.Listener) error {
				s.dynMu.Lock()
				defer s.dynMu.Unlock()

				ensureHandle := func(name string) *router.ProviderHandle {
					if s.istio != nil && s.istio.Coordinator() != nil {
						return s.istio.Coordinator().EnsureRouteHandle(name)
					}
					if h, ok := routeHandles[name]; ok {
						return h
					}
					h := router.NewProviderHandle(nil)
					routeHandles[name] = h
					return h
				}

				built := make([]listener.ListenerConfig, 0, len(listeners))
				nextNames := make(map[string]struct{}, len(listeners))
				for _, lc := range listeners {
					if _, isStatic := s.staticListeners[lc.Name]; isStatic {
						continue
					}
					rc, err := buildListenerConfigWithResolver(lc, s.clusters, s.registry, s.runtime, true, ensureHandle)
					if err != nil {
						return err
					}
					built = append(built, rc)
					nextNames[lc.Name] = struct{}{}
				}
				for _, rc := range built {
					if err := s.listeners.AddOrUpdate(rc); err != nil {
						return err
					}
				}
				for oldName := range s.dynamicListeners {
					if _, stillPresent := nextNames[oldName]; !stillPresent {
						s.listeners.Remove(oldName)
					}
				}
				s.dynamicListeners = nextNames
				return nil
			},
			EnableM3Resources: cfg.AIGateway != nil,
			Registry:          s.registry,
			DialOptions:       o.adsDialOptions,
		})
		if err != nil {
			s.clusters.Close()
			s.listeners.Close()
			_ = s.runtime.Close(context.Background())
			return nil, err
		}
		s.istio = mod
	}

	s.admin = admin.New(admin.Dependencies{
		Address:    cfg.Admin.Address,
		Ready:      s.ready,
		Stats:      func() any { return s.registry.Snapshot() },
		Prometheus: func(w nethttp.ResponseWriter) { s.registry.WritePrometheus(w) },
		Clusters:   func() any { return s.clusters.Snapshot() },
		Listeners:  func() any { return s.listeners.Snapshot() },
		ConfigDump: s.configDump,
		ServerInfo: s.serverInfo,
		XDS:        s.xdsStatus,
		Reporting:  func() any { return s.runtime.ReportingStatus() },
	})
	return s, nil
}

// Start starts the admin server and (if configured) the ADS client loop.
// Data plane listeners are already accepting after New.
func (s *Server) Start() error {
	if err := s.admin.Start(); err != nil { //启动admin服务器
		s.listeners.Close()
		s.clusters.Close()
		if s.runtime != nil {
			_ = s.runtime.Close(context.Background())
		}
		return err
	}
	if s.istio != nil {
		s.istio.Start()
	}
	log.Printf("go-voy %s started: node=%s listeners=%d clusters=%d admin=%s ads=%v",
		Version, s.cfg.Node.ID, len(s.cfg.StaticResources.Listeners), len(s.cfg.StaticResources.Clusters), s.cfg.Admin.Address, s.istio != nil)
	return nil
}

// Shutdown drains listeners, stops ADS, closes clusters and stops the admin server.
func (s *Server) Shutdown(ctx context.Context) error {
	if !s.draining.CompareAndSwap(false, true) {
		return nil
	}
	log.Printf("go-voy draining listeners")

	done := make(chan struct{})
	go func() {
		s.listeners.Drain(5 * time.Second)
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		s.listeners.Close()
	}

	if s.istio != nil {
		s.istio.Close()
	}
	_ = s.runtime.Close(ctx)
	s.clusters.Close()

	adminCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := s.admin.Close(adminCtx)
	log.Printf("go-voy stopped")
	return err
}

// Clusters exposes the cluster manager (tests and embedding).
func (s *Server) Clusters() *upstream.Manager { return s.clusters }

// Listeners exposes the listener manager (tests and embedding).
func (s *Server) Listeners() *listener.Manager { return s.listeners }

// Stats exposes the metric registry (tests and embedding).
func (s *Server) Stats() *stats.Registry { return s.registry }

// Ready reports whether the data plane is live and all required xDS resources
// have completed initial sync and warming.
func (s *Server) Ready() bool { return s.ready() }

func (s *Server) ready() bool {
	if s.draining.Load() {
		return false
	}
	if s.istio != nil && !s.istio.Ready() {
		return false
	}
	return true
}

func (s *Server) xdsStatus() any {
	if s.istio == nil {
		return nil
	}
	return s.istio.Status()
}

func (s *Server) configDump() any {
	dump := map[string]any{
		"bootstrap": s.cfg.Redacted(),
		"clusters":  s.clusters.Snapshot(),
		"listeners": s.listeners.Snapshot(),
		"reporting": s.runtime.ReportingStatus(),
	}
	if s.istio != nil {
		dump["xds"] = s.istio.Status()
	}
	return dump
}

func (s *Server) serverInfo() any {
	state := "LIVE"
	if s.draining.Load() {
		state = "DRAINING"
	} else if !s.ready() {
		state = "WARMING"
	}
	return map[string]any{
		"version":        Version,
		"state":          state,
		"uptime_seconds": int(time.Since(s.startTime).Seconds()),
		"node_id":        s.cfg.Node.ID,
		"node_cluster":   s.cfg.Node.Cluster,
		"listener_count": len(s.listeners.Snapshot()),
		"cluster_count":  len(s.clusters.Names()),
	}
}

func buildListenerConfig(cfg config.Listener, cm *upstream.Manager, registry *stats.Registry, rt *GatewayRuntime, hasADS bool, routeHandles map[string]*router.ProviderHandle) (listener.ListenerConfig, error) {
	return buildListenerConfigWithResolver(cfg, cm, registry, rt, hasADS, func(name string) *router.ProviderHandle {
		h := routeHandles[name]
		if h == nil {
			h = router.NewProviderHandle(nil)
			routeHandles[name] = h
		}
		return h
	})
}

func buildListenerConfigWithResolver(cfg config.Listener, cm *upstream.Manager, registry *stats.Registry, rt *GatewayRuntime, hasADS bool, resolveRoute func(string) *router.ProviderHandle) (listener.ListenerConfig, error) {
	out := listener.ListenerConfig{
		Name:                     cfg.Name,
		Address:                  cfg.Address,
		MaxConcurrentConnections: cfg.MaxConcurrentConnections,
	}
	if cfg.TLS != nil && cfg.TLS.Enabled {
		out.TLS = &listener.TLSConfig{
			Enabled:                 true,
			CertFile:                cfg.TLS.CertFile,
			KeyFile:                 cfg.TLS.KeyFile,
			CAFile:                  cfg.TLS.CAFile,
			ServerCertificateSecret: cfg.TLS.ServerCertificateSecret,
			ValidationContextSecret: cfg.TLS.ValidationContextSecret,
			RequireClientCert:       cfg.TLS.RequireClientCert,
			ALPNProtocols:           append([]string(nil), cfg.TLS.ALPNProtocols...),
			MinVersion:              cfg.TLS.MinVersion,
			Secrets:                 rt.Secrets,
		}
	}
	for _, chainCfg := range cfg.FilterChains {
		chain := listener.FilterChainConfig{Name: chainCfg.Name}
		if chainCfg.Match != nil {
			chain.Match = &listener.FilterChainMatch{
				DestinationPort:      chainCfg.Match.DestinationPort,
				ServerNames:          append([]string(nil), chainCfg.Match.ServerNames...),
				TransportProtocol:    chainCfg.Match.TransportProtocol,
				ApplicationProtocols: append([]string(nil), chainCfg.Match.ApplicationProtocols...),
			}
		}
		for _, filterCfg := range chainCfg.Filters {
			if filterCfg.Name == "envoy.filters.network.http_connection_manager" {
				hcmCfg, factories, sinks, err := buildHCMDeps(filterCfg, cm, registry, rt, hasADS, resolveRoute)
				if err != nil {
					return listener.ListenerConfig{}, fmt.Errorf("filter_chain %q: %w", chainCfg.Name, err)
				}
				chain.Filters = append(chain.Filters, hcm.New(hcmCfg, factories, sinks, registry))
				if out.TLS != nil {
					h2Srv, err := h2.New(h2.Config{
						StatPrefix:        hcmCfg.StatPrefix,
						ServerName:        hcmCfg.ServerName,
						RequestTimeout:    hcmCfg.RequestTimeout.Std(),
						HeaderReadTimeout: hcmCfg.HeaderReadTimeout.Std(),
						IdleTimeout:       hcmCfg.IdleTimeout.Std(),
						MaxRequestBytes:   hcmCfg.MaxRequestBytes,
						TrustedProxies:    hcmCfg.TrustedProxies,
						CORS:              hcmCfg.CORS,
						Factories:         factories,
						Sinks:             sinks,
						Registry:          registry,
					})
					if err != nil {
						return listener.ListenerConfig{}, fmt.Errorf("filter_chain %q h2: %w", chainCfg.Name, err)
					}
					chain.H2Handler = h2Srv.ServeConn
					if out.H2Handler == nil {
						out.H2Handler = h2Srv.ServeConn
					}
					prevDrain := out.H2Drain
					out.H2Drain = func(ctx context.Context) error {
						var e1, e2 error
						if prevDrain != nil {
							e1 = prevDrain(ctx)
						}
						e2 = h2Srv.Shutdown(ctx)
						if e1 != nil {
							return e1
						}
						return e2
					}
					prevClose := out.H2Close
					out.H2Close = func() error {
						var e1, e2 error
						if prevClose != nil {
							e1 = prevClose()
						}
						e2 = h2Srv.Close()
						if e1 != nil {
							return e1
						}
						return e2
					}
				}
				continue
			}
			factory, err := buildNetworkFilter(filterCfg, cm, registry, rt, hasADS)
			if err != nil {
				return listener.ListenerConfig{}, fmt.Errorf("filter_chain %q: %w", chainCfg.Name, err)
			}
			chain.Filters = append(chain.Filters, factory)
		}
		out.FilterChains = append(out.FilterChains, chain)
	}
	return out, nil
}

func buildNetworkFilter(cfg config.FilterConfig, cm *upstream.Manager, registry *stats.Registry, _ *GatewayRuntime, _ bool) (network.FilterFactory, error) {
	switch cfg.Name {
	case "envoy.filters.network.tcp_proxy":
		var proxyCfg qfilter.Config
		if err := cfg.Decode(&proxyCfg); err != nil {
			return nil, fmt.Errorf("decode tcp_proxy config: %w", err)
		}
		if proxyCfg.Cluster == "" {
			return nil, fmt.Errorf("tcp_proxy: cluster is required")
		}
		if cm.Get(proxyCfg.Cluster) == nil {
			return nil, fmt.Errorf("tcp_proxy: unknown cluster %q", proxyCfg.Cluster)
		}
		return qfilter.New(proxyCfg, cm, registry), nil
	default:
		return nil, fmt.Errorf("unsupported network filter %q", cfg.Name)
	}
}

func buildHCMDeps(cfg config.FilterConfig, cm *upstream.Manager, registry *stats.Registry, rt *GatewayRuntime, hasADS bool, resolveRoute func(string) *router.ProviderHandle) (hcm.Config, []voyhttp.FilterFactory, []accesslog.Sink, error) {
	var hcmCfg hcm.Config
	if err := cfg.Decode(&hcmCfg); err != nil {
		return hcm.Config{}, nil, nil, fmt.Errorf("decode http_connection_manager config: %w", err)
	}
	hcmCfg.ApplyDefaults()
	if hcmCfg.RDS != nil && hcmCfg.RouteConfig != nil {
		return hcm.Config{}, nil, nil, fmt.Errorf("http_connection_manager: rds and route_config are mutually exclusive")
	}

	var handle *router.ProviderHandle
	if hcmCfg.RDS != nil {
		if hcmCfg.RDS.RouteConfigName == "" {
			return hcm.Config{}, nil, nil, fmt.Errorf("http_connection_manager: rds.route_config_name is required")
		}
		if !bool(hcmCfg.RDS.ADS) {
			return hcm.Config{}, nil, nil, fmt.Errorf("http_connection_manager: rds.ads must be enabled")
		}
		if !hasADS {
			return hcm.Config{}, nil, nil, fmt.Errorf("http_connection_manager: rds requires istio.ads in bootstrap")
		}
		handle = resolveRoute(hcmCfg.RDS.RouteConfigName)
	} else {
		if hcmCfg.RouteConfig == nil {
			return hcm.Config{}, nil, nil, fmt.Errorf("http_connection_manager: route_config or rds is required")
		}
		if err := validateRouteClusters(hcmCfg.RouteConfig, cm); err != nil {
			return hcm.Config{}, nil, nil, err
		}
		provider, err := router.NewProvider(hcmCfg.RouteConfig)
		if err != nil {
			return hcm.Config{}, nil, nil, err
		}
		handle = router.NewProviderHandle(provider)
	}

	factories := make([]voyhttp.FilterFactory, 0, len(hcmCfg.HTTPFilters))
	hasRouter := false
	for _, filterCfg := range hcmCfg.HTTPFilters {
		switch filterCfg.Name {
		case aigwfilter.FilterName:
			requireAuth := false
			if rt.Security != nil && rt.Security.RequireAuth {
				requireAuth = true
			}
			factories = append(factories, aigwfilter.NewFactory(aigwfilter.Dependencies{
				NodeID:          rt.NodeID,
				RouteHandle:     handle,
				Snapshots:       rt.Snapshots,
				Secrets:         rt.Secrets,
				Selector:        rt.Selector,
				Cooldown:        rt.Cooldown,
				Policy:          rt.Policy,
				UsageReporter:   rt.Usage,
				BillingReporter: rt.Billing,
				Metrics:         rt.Metrics,
				Security:        rt.Security,
				Guardrails:      rt.Guardrails,
				Cache:           rt.Cache,
				Adaptive:        rt.Adaptive,
				RouteEngine:     rt.RouteEngine,
				RequireAuth:     requireAuth,
			}))
		case "envoy.filters.http.router":
			hasRouter = true
			factories = append(factories, router.NewDynamicFactory(
				cm,
				handle,
				registry.Scope("http."+hcmCfg.StatPrefix+".router."),
				hcmCfg.RequestTimeout.Std(),
			))
		default:
			return hcm.Config{}, nil, nil, fmt.Errorf("unsupported HTTP filter %q", filterCfg.Name)
		}
	}
	if !hasRouter {
		return hcm.Config{}, nil, nil, fmt.Errorf("http_connection_manager: envoy.filters.http.router is required")
	}

	sinks, err := accesslog.NewSinks(hcmCfg.AccessLog)
	if err != nil {
		return hcm.Config{}, nil, nil, err
	}
	return hcmCfg, factories, sinks, nil
}

func validateRouteClusters(cfg *config.RouteConfig, cm *upstream.Manager) error {
	for _, vh := range cfg.VirtualHosts {
		for _, route := range vh.Routes {
			if route.Route.AI != nil {
				continue
			}
			if route.Route.Cluster == "" {
				return fmt.Errorf("route %q: cluster is required", route.Name)
			}
			if cm.Get(route.Route.Cluster) == nil {
				return fmt.Errorf("route %q: unknown cluster %q", route.Name, route.Route.Cluster)
			}
		}
	}
	return nil
}
