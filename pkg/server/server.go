// Package server wires configuration into the data plane components and owns
// the process lifecycle. It maps to source/server/instance_impl plus the
// bootstrap portion of source/server/configuration_impl.
package server

import (
	"context"
	"fmt"
	"log"
	"sync/atomic"
	"time"

	"go-voy/pkg/accesslog"
	"go-voy/pkg/admin"
	"go-voy/pkg/config"
	qfilter "go-voy/pkg/filter/network/tcpproxy"
	"go-voy/pkg/hcm"
	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/listener"
	"go-voy/pkg/network"
	"go-voy/pkg/router"
	"go-voy/pkg/stats"
	"go-voy/pkg/upstream"
)

// Version is reported by the admin server.
const Version = "0.1.0"

// Server is the composed data plane.
type Server struct {
	cfg       *config.Bootstrap
	registry  *stats.Registry
	clusters  *upstream.Manager // 负责整个进程里「后端服务器组」的登记、查找和生命周期
	listeners *listener.Manager
	admin     *admin.Server
	startTime time.Time
	draining  atomic.Bool
}

// New builds clusters, listeners and the admin server. Listener sockets are
// bound here so configuration errors fail fast.
func New(cfg *config.Bootstrap) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	s := &Server{
		cfg:       cfg,
		registry:  stats.NewRegistry(),
		startTime: time.Now(),
	}
	s.clusters = upstream.NewManager(s.registry.Scope("")) //scope是隔离域，前缀为空说明是根隔离域
	for i, clusterCfg := range cfg.StaticResources.Clusters {
		if err := s.clusters.AddOrUpdate(clusterCfg); err != nil {
			s.clusters.Close()
			return nil, fmt.Errorf("static_resources.clusters[%d]: %w", i, err)
		}
	}

	s.listeners = listener.NewManager(s.registry)
	for i, listenerCfg := range cfg.StaticResources.Listeners { // 实例化yaml里的每个cluster
		runtimeCfg, err := buildListenerConfig(listenerCfg, s.clusters, s.registry)
		if err != nil {
			s.clusters.Close()
			s.listeners.Close()
			return nil, fmt.Errorf("static_resources.listeners[%d]: %w", i, err)
		}
		if err := s.listeners.AddOrUpdate(runtimeCfg); err != nil {
			s.clusters.Close()
			s.listeners.Close()
			return nil, err
		}
	}

	s.admin = admin.New(admin.Dependencies{
		Address:    cfg.Admin.Address,
		Ready:      func() bool { return !s.draining.Load() },
		Stats:      func() any { return s.registry.Snapshot() },
		Clusters:   func() any { return s.clusters.Snapshot() },
		Listeners:  func() any { return s.listeners.Snapshot() },
		ConfigDump: s.configDump,
		ServerInfo: s.serverInfo,
	})
	return s, nil
}

// Start starts the admin server. Data plane listeners are already accepting
// after New.
func (s *Server) Start() error {
	if err := s.admin.Start(); err != nil { //启动admin服务器
		s.listeners.Close()
		s.clusters.Close()
		return err
	}
	log.Printf("go-voy %s started: node=%s listeners=%d clusters=%d admin=%s",
		Version, s.cfg.Node.ID, len(s.cfg.StaticResources.Listeners), len(s.cfg.StaticResources.Clusters), s.cfg.Admin.Address)
	return nil
}

// Shutdown drains listeners, closes clusters and stops the admin server.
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

func (s *Server) configDump() any {
	return map[string]any{
		"bootstrap": s.cfg,
		"clusters":  s.clusters.Snapshot(),
		"listeners": s.listeners.Snapshot(),
	}
}

func (s *Server) serverInfo() any {
	state := "LIVE"
	if s.draining.Load() {
		state = "DRAINING"
	}
	return map[string]any{
		"version":        Version,
		"state":          state,
		"uptime_seconds": int(time.Since(s.startTime).Seconds()),
		"node_id":        s.cfg.Node.ID,
		"node_cluster":   s.cfg.Node.Cluster,
		"listener_count": len(s.cfg.StaticResources.Listeners),
		"cluster_count":  len(s.cfg.StaticResources.Clusters),
	}
}

func buildListenerConfig(cfg config.Listener, cm *upstream.Manager, registry *stats.Registry) (listener.ListenerConfig, error) {
	out := listener.ListenerConfig{Name: cfg.Name, Address: cfg.Address}
	for _, chainCfg := range cfg.FilterChains {
		chain := listener.FilterChainConfig{Name: chainCfg.Name}
		for _, filterCfg := range chainCfg.Filters {
			factory, err := buildNetworkFilter(filterCfg, cm, registry)
			if err != nil {
				return listener.ListenerConfig{}, fmt.Errorf("filter_chain %q: %w", chainCfg.Name, err)
			}
			chain.Filters = append(chain.Filters, factory)
		}
		out.FilterChains = append(out.FilterChains, chain)
	}
	return out, nil
}

func buildNetworkFilter(cfg config.FilterConfig, cm *upstream.Manager, registry *stats.Registry) (network.FilterFactory, error) {
	switch cfg.Name {
	case "envoy.filters.network.http_connection_manager":
		return buildHCM(cfg, cm, registry)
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

func buildHCM(cfg config.FilterConfig, cm *upstream.Manager, registry *stats.Registry) (network.FilterFactory, error) {
	var hcmCfg hcm.Config
	if err := cfg.Decode(&hcmCfg); err != nil {
		return nil, fmt.Errorf("decode http_connection_manager config: %w", err)
	}
	hcmCfg.ApplyDefaults()
	if hcmCfg.RDS != nil && hcmCfg.RouteConfig == nil {
		return nil, fmt.Errorf("http_connection_manager: rds is not implemented; use route_config")
	}
	if hcmCfg.RouteConfig == nil {
		return nil, fmt.Errorf("http_connection_manager: route_config is required")
	}
	if err := validateRouteClusters(hcmCfg.RouteConfig, cm); err != nil {
		return nil, err
	}
	provider, err := router.NewProvider(hcmCfg.RouteConfig)
	if err != nil {
		return nil, err
	}

	factories := make([]voyhttp.FilterFactory, 0, len(hcmCfg.HTTPFilters))
	for _, filterCfg := range hcmCfg.HTTPFilters {
		switch filterCfg.Name {
		case "envoy.filters.http.router":
			factories = append(factories, router.NewFactory(
				cm,
				provider,
				registry.Scope("http."+hcmCfg.StatPrefix+".router."),
				hcmCfg.RequestTimeout.Std(),
			))
		default:
			return nil, fmt.Errorf("unsupported HTTP filter %q", filterCfg.Name)
		}
	}
	if len(factories) == 0 {
		return nil, fmt.Errorf("http_connection_manager: envoy.filters.http.router is required")
	}

	sinks, err := accesslog.NewSinks(hcmCfg.AccessLog)
	if err != nil {
		return nil, err
	}
	return hcm.New(hcmCfg, factories, sinks, registry), nil
}

func validateRouteClusters(cfg *config.RouteConfig, cm *upstream.Manager) error {
	for _, vh := range cfg.VirtualHosts {
		for _, route := range vh.Routes {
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
