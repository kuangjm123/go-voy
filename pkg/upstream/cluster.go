package upstream

import (
	"context"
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

const defaultDNSTimeout = 5 * time.Second

type clusterStats struct {
	membershipTotal    *stats.Gauge
	membershipHealthy  *stats.Gauge
	healthCheckAttempt *stats.Counter
	healthCheckSuccess *stats.Counter
	healthCheckFailure *stats.Counter
}

// Cluster is a static set of endpoints plus a load balancer and optional
// active health checking. It maps to Envoy's Upstream::ClusterImplBase.
type Cluster struct {
	name        string
	cfg         config.Cluster
	lb          LoadBalancer
	poolCfg     PoolConfig
	tlsProvider TLSConfigProvider

	mu    sync.RWMutex
	hosts atomic.Pointer[[]*Host]

	scope *stats.Scope
	stats *clusterStats

	hcMu           sync.Mutex
	healthCheckers []*healthChecker
	bgOnce         sync.Once
	bgStarted      atomic.Bool
	retireMu       sync.Mutex
	retireDone     chan struct{}
	retireWG       sync.WaitGroup
	active         atomic.Int64
	closed         atomic.Bool
}

func (c *Cluster) loadHosts() []*Host {
	p := c.hosts.Load()
	if p == nil {
		return nil
	}
	return *p
}

func (c *Cluster) storeHosts(hosts []*Host) {
	cp := hosts
	c.hosts.Store(&cp)
}

// NewCluster builds a cluster from static or dynamic config without an SDS store.
func NewCluster(cfg config.Cluster, root *stats.Scope) (*Cluster, error) {
	return NewClusterWithSecrets(cfg, root, nil)
}

// NewClusterWithSecrets builds a cluster with optional SDS secret resolution
// for upstream TLS/mTLS and starts its background health check and DNS refresh
// loops immediately.
func NewClusterWithSecrets(cfg config.Cluster, root *stats.Scope, secrets *secret.Store) (*Cluster, error) {
	c, err := newClusterWithSecrets(cfg, root, secrets, true)
	if err != nil {
		return nil, err
	}
	return c, nil
}

func newClusterWithSecrets(cfg config.Cluster, root *stats.Scope, secrets *secret.Store, startBg bool) (*Cluster, error) {
	scope := root.Scope("cluster." + cfg.Name + ".")
	c := &Cluster{
		name:       cfg.Name,
		cfg:        cfg,
		lb:         NewLoadBalancer(cfg.LBPolicy),
		scope:      scope,
		retireDone: make(chan struct{}),
		stats: &clusterStats{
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
	c.tlsProvider = tlsProvider
	c.poolCfg = poolCfg

	var initialHosts []*Host
	for _, locality := range cfg.LoadAssignment.Endpoints {
		for _, ep := range locality.LBEndpoints {
			addrs, err := resolveEndpoint(ep.Endpoint.Address.SocketAddress)
			if err != nil {
				c.Close()
				return nil, fmt.Errorf("cluster %q: %w", cfg.Name, err)
			}
			for _, addr := range addrs {
				hostScope := scope.Scope("host." + sanitizeStatName(addr.dialAddr) + ".")
				initialHosts = append(initialHosts, newHost(addr.dialAddr, addr.originalHost, addr.port, ep.Weight, ep.Metadata, poolCfg, hostScope))
			}
		}
	}
	if len(initialHosts) == 0 && !strings.EqualFold(cfg.Type, "EDS") {
		return nil, fmt.Errorf("cluster %q: no endpoints", cfg.Name)
	}
	c.storeHosts(initialHosts)
	c.stats.membershipTotal.Set(int64(len(initialHosts)))
	c.updateHealthyGauge()
	if startBg {
		c.StartBackground()
	}
	return c, nil
}

// StartBackground starts active health checking and STRICT_DNS refresh loops
// once. Safe to call multiple times or after Close().
func (c *Cluster) StartBackground() {
	if c == nil || c.closed.Load() {
		return
	}
	c.bgOnce.Do(func() {
		c.bgStarted.Store(true)
		c.startHealthCheckers(c.loadHosts())
		c.startDNSRefresh()
	})
}

func (c *Cluster) startDNSRefresh() {
	if !strings.EqualFold(c.cfg.Type, "STRICT_DNS") {
		return
	}
	hasHostname := false
	for _, locality := range c.cfg.LoadAssignment.Endpoints {
		for _, ep := range locality.LBEndpoints {
			if net.ParseIP(ep.Endpoint.Address.SocketAddress.Address) == nil {
				hasHostname = true
				break
			}
		}
	}
	if !hasHostname {
		return
	}
	c.retireWG.Add(1)
	go func() {
		defer c.retireWG.Done()
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-c.retireDone:
				return
			case <-ticker.C:
				if c.closed.Load() {
					return
				}
				c.mu.RLock()
				la := c.cfg.LoadAssignment
				c.mu.RUnlock()
				_ = c.UpdateHosts(la)
			}
		}
	}()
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
		ctx, cancel := context.WithTimeout(context.Background(), defaultDNSTimeout)
		ips, err := net.DefaultResolver.LookupHost(ctx, host)
		cancel()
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

// SetBlockPrivateIPs toggles dial-time SSRF blocking for this cluster and its hosts.
func (c *Cluster) SetBlockPrivateIPs(block bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.poolCfg.BlockPrivateIPs = block
	for _, h := range c.loadHosts() {
		if h != nil && h.pool != nil {
			h.pool.setBlockPrivateIPs(block)
		}
	}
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
	for _, h := range c.loadHosts() {
		total += h.ActiveRequests()
	}
	return total
}

func (c *Cluster) startHealthCheckers(hosts []*Host) {
	if len(c.cfg.HealthChecks) == 0 || len(hosts) == 0 {
		return
	}
	c.hcMu.Lock()
	defer c.hcMu.Unlock()
	if c.closed.Load() {
		return
	}
	for i := range c.cfg.HealthChecks {
		hc := newHealthChecker(c, c.cfg.HealthChecks[i], c.tlsProvider, hosts)
		c.healthCheckers = append(c.healthCheckers, hc)
		hc.start()
	}
}

func (c *Cluster) stopHealthCheckers() {
	c.hcMu.Lock()
	checkers := c.healthCheckers
	c.healthCheckers = nil
	c.hcMu.Unlock()
	for _, hc := range checkers {
		hc.stop()
	}
}

// UpdateHosts atomically replaces the endpoint set (from EDS) while reusing
// unchanged Host instances and draining removed hosts asynchronously.
func (c *Cluster) UpdateHosts(la config.LoadAssignment) error {
	if c.closed.Load() {
		return fmt.Errorf("cluster %q is closed", c.name)
	}
	type desiredSpec struct {
		dialAddr     string
		originalHost string
		port         uint32
		weight       uint32
		metadata     map[string]string
	}
	var desired []desiredSpec
	for _, locality := range la.Endpoints {
		for _, ep := range locality.LBEndpoints {
			addrs, err := resolveEndpoint(ep.Endpoint.Address.SocketAddress)
			if err != nil {
				return fmt.Errorf("cluster %q update_hosts: %w", c.name, err)
			}
			w := ep.Weight
			if w == 0 {
				w = 1
			}
			for _, addr := range addrs {
				desired = append(desired, desiredSpec{
					dialAddr:     addr.dialAddr,
					originalHost: addr.originalHost,
					port:         addr.port,
					weight:       w,
					metadata:     ep.Metadata,
				})
			}
		}
	}

	c.mu.Lock()
	curHosts := c.loadHosts()
	used := make([]bool, len(curHosts))
	nextHosts := make([]*Host, 0, len(desired))
	for _, spec := range desired {
		var reused *Host
		for i, old := range curHosts {
			if used[i] {
				continue
			}
			if old.Address == spec.dialAddr &&
				old.OriginalHost == spec.originalHost &&
				old.Port == spec.port &&
				old.Weight == spec.weight &&
				equalStringMap(old.Metadata, spec.metadata) {
				used[i] = true
				reused = old
				break
			}
		}
		if reused != nil {
			nextHosts = append(nextHosts, reused)
			continue
		}
		hostScope := c.scope.Scope("host." + sanitizeStatName(spec.dialAddr) + ".")
		nextHosts = append(nextHosts, newHost(spec.dialAddr, spec.originalHost, spec.port, spec.weight, spec.metadata, c.poolCfg, hostScope))
	}
	var removed []*Host
	for i, old := range curHosts {
		if !used[i] {
			removed = append(removed, old)
		}
	}
	c.storeHosts(nextHosts)
	c.cfg.LoadAssignment = la
	c.mu.Unlock()

	c.stats.membershipTotal.Set(int64(len(nextHosts)))
	c.updateHealthyGauge()
	if c.bgStarted.Load() {
		c.stopHealthCheckers()
		c.startHealthCheckers(nextHosts)
	}

	if len(removed) > 0 {
		c.retireMu.Lock()
		if c.closed.Load() {
			c.retireMu.Unlock()
			for _, h := range removed {
				h.close()
			}
		} else {
			c.retireWG.Add(len(removed))
			for _, h := range removed {
				host := h
				go func() {
					defer c.retireWG.Done()
					c.waitAndCloseHost(host)
				}()
			}
			c.retireMu.Unlock()
		}
	}
	return nil
}

func (c *Cluster) waitAndCloseHost(h *Host) {
	defer h.close()
	if h.ActiveRequests() == 0 {
		return
	}
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(retirePollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-c.retireDone:
			return
		case <-deadline.C:
			return
		case <-ticker.C:
			if h.ActiveRequests() == 0 {
				return
			}
		}
	}
}

func equalStringMap(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if bv, ok := b[k]; !ok || bv != v {
			return false
		}
	}
	return true
}

// PickHost selects a healthy (and non-ejected) host lock-free via atomic hosts
// snapshot. If all healthy hosts are temporarily ejected by passive outlier
// detection, falls back to all healthy hosts rather than blackholing traffic.
// Returns nil only when every endpoint is actively unhealthy.
func (c *Cluster) PickHost(lbCtx *LBContext) *Host {
	now := time.Now()
	hosts := c.loadHosts()
	healthy := make([]*Host, 0, len(hosts))
	var ejected []*Host
	for _, h := range hosts {
		if !h.Healthy() {
			continue
		}
		if h.IsEjected(now) {
			ejected = append(ejected, h)
			continue
		}
		healthy = append(healthy, h)
	}
	if len(healthy) == 0 {
		if len(ejected) == 0 {
			return nil
		}
		healthy = ejected
	}
	return c.lb.ChooseHost(healthy, lbCtx)
}

func (c *Cluster) updateHealthyGauge() {
	healthy := int64(0)
	for _, h := range c.loadHosts() {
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
	hosts := c.loadHosts()
	out := ClusterSnapshot{
		Name:     c.name,
		Type:     c.cfg.Type,
		LBPolicy: c.lb.Name(),
		Hosts:    make([]HostSnapshot, 0, len(hosts)),
	}
	for _, h := range hosts {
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
	c.retireMu.Lock()
	close(c.retireDone)
	c.retireMu.Unlock()
	c.retireWG.Wait()

	c.stopHealthCheckers()
	for _, h := range c.loadHosts() {
		h.close()
	}
}
