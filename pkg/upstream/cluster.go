package upstream

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go-voy/pkg/config"
	"go-voy/pkg/secret"
	"go-voy/pkg/stats"
)

type clusterStats struct {
	upstreamCxTotal    *stats.Counter
	upstreamRqTotal    *stats.Counter
	upstreamRqError    *stats.Counter
	upstreamRqActive   *stats.Gauge
	upstreamRqTime     *stats.Histogram
	membershipTotal    *stats.Gauge
	membershipHealthy  *stats.Gauge
	healthCheckAttempt *stats.Counter
	healthCheckSuccess *stats.Counter
	healthCheckFailure *stats.Counter
}

// Cluster is a static set of endpoints plus a load balancer and optional
// active health checking. It maps to Envoy's Upstream::ClusterImplBase.
type Cluster struct {
	name string
	cfg  config.Cluster
	lb   LoadBalancer

	mu    sync.RWMutex
	hosts []*Host

	scope *stats.Scope
	stats *clusterStats

	healthCheckers []*healthChecker
	hcStopOnce     sync.Once
	active         atomic.Int64
	closed         atomic.Bool
}

// NewCluster builds a cluster from static or dynamic config without an SDS store.
func NewCluster(cfg config.Cluster, root *stats.Scope) (*Cluster, error) {
	return NewClusterWithSecrets(cfg, root, nil)
}

// NewClusterWithSecrets builds a cluster with optional SDS secret resolution
// for upstream TLS/mTLS.
func NewClusterWithSecrets(cfg config.Cluster, root *stats.Scope, secrets *secret.Store) (*Cluster, error) {
	scope := root.Scope("cluster." + cfg.Name + ".")
	c := &Cluster{
		name:  cfg.Name,
		cfg:   cfg,
		lb:    NewLoadBalancer(cfg.LBPolicy),
		scope: scope,
		stats: &clusterStats{
			upstreamCxTotal:    scope.Counter("upstream_cx_total"),
			upstreamRqTotal:    scope.Counter("upstream_rq_total"),
			upstreamRqError:    scope.Counter("upstream_rq_error"),
			upstreamRqActive:   scope.Gauge("upstream_rq_active"),
			upstreamRqTime:     scope.Histogram("upstream_rq_time"),
			membershipTotal:    scope.Gauge("membership_total"),
			membershipHealthy:  scope.Gauge("membership_healthy"),
			healthCheckAttempt: scope.Counter("health_check.attempt"),
			healthCheckSuccess: scope.Counter("health_check.success"),
			healthCheckFailure: scope.Counter("health_check.failure"),
		},
	}

	tlsProvider, err := buildTLSProvider(cfg.TLS, secrets)
	if err != nil {
		return nil, fmt.Errorf("cluster %q: %w", cfg.Name, err)
	}

	poolCfg := PoolConfig{
		ConnectTimeout:   cfg.ConnectTimeout.Std(),
		IdleTimeout:      cfg.IdleTimeout.Std(),
		MaxConnections:   cfg.MaxConnections,
		MaxResponseBytes: cfg.MaxResponseBytes,
		TLSProvider:      tlsProvider,
	}
	if cfg.TLS != nil {
		poolCfg.ServerName = cfg.TLS.SNI
	}
	for _, locality := range cfg.LoadAssignment.Endpoints {
		for _, ep := range locality.LBEndpoints {
			addrs, err := resolveEndpoint(ep.Endpoint.Address.SocketAddress)
			if err != nil {
				c.Close()
				return nil, fmt.Errorf("cluster %q: %w", cfg.Name, err)
			}
			for _, addr := range addrs {
				hostScope := scope.Scope("host." + sanitizeStatName(addr.dialAddr) + ".")
				c.hosts = append(c.hosts, newHost(addr.dialAddr, addr.originalHost, addr.port, ep.Weight, ep.Metadata, poolCfg, hostScope))
			}
		}
	}
	if len(c.hosts) == 0 {
		return nil, fmt.Errorf("cluster %q: no endpoints", cfg.Name)
	}
	c.stats.membershipTotal.Set(int64(len(c.hosts)))
	c.updateHealthyGauge()

	for i := range cfg.HealthChecks {
		hc := newHealthChecker(c, cfg.HealthChecks[i], tlsProvider)
		c.healthCheckers = append(c.healthCheckers, hc)
		hc.start()
	}
	return c, nil
}

type resolvedEndpoint struct {
	dialAddr     string
	originalHost string
	port         uint32
}

func resolveEndpoint(addr config.SocketAddress) ([]resolvedEndpoint, error) {
	host := addr.Address
	port := strconv.Itoa(int(addr.PortValue))
	if net.ParseIP(host) == nil {
		ips, err := net.LookupHost(host)
		if err != nil {
			return nil, fmt.Errorf("resolve %s: %w", host, err)
		}
		out := make([]resolvedEndpoint, 0, len(ips))
		for _, ip := range ips {
			out = append(out, resolvedEndpoint{
				dialAddr:     net.JoinHostPort(ip, port),
				originalHost: host,
				port:         addr.PortValue,
			})
		}
		return out, nil
	}
	return []resolvedEndpoint{{
		dialAddr:     net.JoinHostPort(host, port),
		originalHost: host,
		port:         addr.PortValue,
	}}, nil
}

func buildTLSProvider(cfg *config.UpstreamTLSConfig, secrets *secret.Store) (TLSConfigProvider, error) {
	if cfg == nil || !cfg.Enabled {
		return nil, nil
	}

	var staticRootCAs *x509.CertPool
	if cfg.CAFile != "" {
		pemBytes, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("tls ca_file %q: %w", cfg.CAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("tls ca_file %q: invalid PEM", cfg.CAFile)
		}
		staticRootCAs = pool
	}

	var staticCert *tls.Certificate
	if cfg.CertFile != "" || cfg.KeyFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("tls client keypair: %w", err)
		}
		staticCert = &cert
	}

	return func() (*tls.Config, uint64, error) {
		tlsCfg := &tls.Config{
			MinVersion: tls.VersionTLS12,
			ServerName: cfg.SNI,
		}
		var gen uint64 = 1

		switch {
		case cfg.ValidationContextSecret != "":
			if secrets == nil {
				return nil, 0, fmt.Errorf("validation_context_secret %q requires secret store", cfg.ValidationContextSecret)
			}
			pool, vGen, ok := secrets.GetValidationContext(cfg.ValidationContextSecret)
			if !ok {
				return nil, 0, fmt.Errorf("validation_context_secret %q not found", cfg.ValidationContextSecret)
			}
			tlsCfg.RootCAs = pool
			gen ^= vGen
		case staticRootCAs != nil:
			tlsCfg.RootCAs = staticRootCAs
		case !cfg.UseSystemRoots:
			return nil, 0, fmt.Errorf("tls enabled without root CAs")
		}

		if cfg.ClientCertificateSecret != "" {
			if secrets == nil {
				return nil, 0, fmt.Errorf("client_certificate_secret %q requires secret store", cfg.ClientCertificateSecret)
			}
			cert, cGen, ok := secrets.GetTLSCertificate(cfg.ClientCertificateSecret)
			if !ok {
				return nil, 0, fmt.Errorf("client_certificate_secret %q not found", cfg.ClientCertificateSecret)
			}
			tlsCfg.Certificates = []tls.Certificate{cert}
			gen ^= cGen << 16
		} else if staticCert != nil {
			tlsCfg.Certificates = []tls.Certificate{*staticCert}
		}

		return tlsCfg, gen, nil
	}, nil
}

func sanitizeStatName(s string) string {
	return strings.NewReplacer(":", "_", ".", "_", "[", "", "]", "").Replace(s)
}

// Name returns the cluster name.
func (c *Cluster) Name() string { return c.name }

// LBPolicy returns the configured load balancer name.
func (c *Cluster) LBPolicy() string { return c.lb.Name() }

// ConnectTimeout returns the configured upstream connect timeout.
func (c *Cluster) ConnectTimeout() time.Duration { return c.cfg.ConnectTimeout.Std() }

// Config returns the configuration this cluster was built from.
func (c *Cluster) Config() config.Cluster { return c.cfg }

// BeginUse marks an in-flight request using this cluster so retiring does not
// close its pools while the request is executing. Call the returned release
// function when done.
func (c *Cluster) BeginUse() func() {
	c.active.Add(1)
	return func() {
		c.active.Add(-1)
	}
}

// ActiveRequests reports the total number of in-flight requests on this
// cluster (including both cluster-level refs and host round-trips).
func (c *Cluster) ActiveRequests() int64 {
	total := c.active.Load()
	c.mu.RLock()
	for _, h := range c.hosts {
		total += h.ActiveRequests()
	}
	c.mu.RUnlock()
	return total
}

func (c *Cluster) stopHealthCheckers() {
	c.hcStopOnce.Do(func() {
		for _, hc := range c.healthCheckers {
			hc.stop()
		}
	})
}

// PickHost selects a healthy host. It returns nil when every endpoint is
// unhealthy; the router turns that into a 503.
func (c *Cluster) PickHost(lbCtx *LBContext) *Host {
	c.mu.RLock()
	healthy := make([]*Host, 0, len(c.hosts))
	for _, h := range c.hosts {
		if h.Healthy() {
			healthy = append(healthy, h)
		}
	}
	c.mu.RUnlock()
	if len(healthy) == 0 {
		return nil
	}
	return c.lb.ChooseHost(healthy, lbCtx)
}

func (c *Cluster) updateHealthyGauge() {
	c.mu.RLock()
	defer c.mu.RUnlock()
	healthy := int64(0)
	for _, h := range c.hosts {
		if h.Healthy() {
			healthy++
		}
	}
	c.stats.membershipHealthy.Set(healthy)
}

// ClusterSnapshot is the admin/debug view of a cluster.
type ClusterSnapshot struct {
	Name     string         `json:"name"`
	Type     string         `json:"type"`
	LBPolicy string         `json:"lb_policy"`
	Hosts    []HostSnapshot `json:"hosts"`
}

// Snapshot returns a copy of the cluster state.
func (c *Cluster) Snapshot() ClusterSnapshot {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := ClusterSnapshot{
		Name:     c.name,
		Type:     c.cfg.Type,
		LBPolicy: c.lb.Name(),
		Hosts:    make([]HostSnapshot, 0, len(c.hosts)),
	}
	for _, h := range c.hosts {
		out.Hosts = append(out.Hosts, HostSnapshot{
			Address:        h.Address,
			Healthy:        h.Healthy(),
			Weight:         h.Weight,
			Metadata:       h.Metadata,
			ActiveRequests: h.ActiveRequests(),
		})
	}
	return out
}

// Close stops health checking and closes idle upstream connections.
func (c *Cluster) Close() {
	if !c.closed.CompareAndSwap(false, true) {
		return
	}
	c.stopHealthCheckers()
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, h := range c.hosts {
		h.close()
	}
}
