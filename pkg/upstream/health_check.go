package upstream

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	nethttp "net/http"
	"sync"
	"time"

	"go-voy/pkg/config"
)

type hostHealthState struct {
	successes uint32
	failures  uint32
}

// healthChecker runs one active health check configuration against every host
// in a cluster. Hosts start healthy; state changes only after the configured
// threshold is reached.
type healthChecker struct {
	cluster     *Cluster
	cfg         config.HealthCheck
	tlsProvider TLSConfigProvider
	hosts       []*Host
	ctx         context.Context
	cancel      context.CancelFunc
	stopCh      chan struct{}
	wg          sync.WaitGroup

	mu         sync.Mutex
	states     map[*Host]*hostHealthState
	hostClient map[*Host]*cachedHCClient
}

type cachedHCClient struct {
	gen    uint64
	client *nethttp.Client
	tr     *nethttp.Transport
}

func newHealthChecker(cluster *Cluster, cfg config.HealthCheck, tlsProvider TLSConfigProvider, hosts []*Host) *healthChecker {
	states := make(map[*Host]*hostHealthState, len(hosts))
	for _, host := range hosts {
		states[host] = &hostHealthState{}
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &healthChecker{
		cluster:     cluster,
		cfg:         cfg,
		tlsProvider: tlsProvider,
		hosts:       append([]*Host(nil), hosts...),
		ctx:         ctx,
		cancel:      cancel,
		stopCh:      make(chan struct{}),
		states:      states,
		hostClient:  make(map[*Host]*cachedHCClient, len(hosts)),
	}
}

func (h *healthChecker) start() {
	for _, host := range h.hosts {
		h.wg.Add(1)
		go h.loop(host)
	}
}

func (h *healthChecker) stop() {
	h.cancel()
	close(h.stopCh)
	h.wg.Wait()
	h.mu.Lock()
	for _, hc := range h.hostClient {
		if hc != nil && hc.tr != nil {
			hc.tr.CloseIdleConnections()
		}
	}
	h.hostClient = nil
	h.mu.Unlock()
}

func (h *healthChecker) loop(host *Host) {
	defer h.wg.Done()
	h.runCheck(host)

	interval := h.cfg.Interval.Std()
	if interval <= 0 {
		interval = 10 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-h.stopCh:
			return
		case <-ticker.C:
			h.runCheck(host)
		}
	}
}

func (h *healthChecker) runCheck(host *Host) {
	h.cluster.stats.healthCheckAttempt.Inc()
	ok := h.check(host)
	if ok {
		h.cluster.stats.healthCheckSuccess.Inc()
	} else {
		h.cluster.stats.healthCheckFailure.Inc()
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	state := h.states[host]
	if state == nil {
		state = &hostHealthState{}
		h.states[host] = state
	}
	if ok {
		state.failures = 0
		state.successes++
		if !host.Healthy() && state.successes >= h.cfg.HealthyThreshold {
			host.SetHealthy(true)
			state.successes = 0
			h.cluster.updateHealthyGauge()
		}
		return
	}
	state.successes = 0
	state.failures++
	if host.Healthy() && state.failures >= h.cfg.UnhealthyThreshold {
		host.SetHealthy(false)
		state.failures = 0
		h.cluster.updateHealthyGauge()
	}
}

func (h *healthChecker) clientForHost(host *Host, timeout time.Duration) (*nethttp.Client, string, error) {
	scheme := "http"
	var tlsCfg *tls.Config
	var gen uint64
	if h.tlsProvider != nil {
		scheme = "https"
		rawCfg, g, err := h.tlsProvider()
		if err != nil {
			return nil, "", err
		}
		cloned := rawCfg.Clone()
		if cloned.MinVersion == 0 {
			cloned.MinVersion = tls.VersionTLS12
		}
		if cloned.ServerName == "" {
			cloned.ServerName = host.OriginalHost
		}
		tlsCfg = cloned
		gen = g
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if existing := h.hostClient[host]; existing != nil && existing.gen == gen {
		return existing.client, scheme, nil
	} else if existing != nil && existing.tr != nil {
		existing.tr.CloseIdleConnections()
	}

	dialAddr := host.Address
	tr := &nethttp.Transport{
		TLSClientConfig: tlsCfg,
		MaxIdleConns:    2,
		IdleConnTimeout: 30 * time.Second,
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{Timeout: timeout}).DialContext(ctx, network, dialAddr)
		},
	}
	cli := &nethttp.Client{Timeout: timeout, Transport: tr}
	h.hostClient[host] = &cachedHCClient{gen: gen, client: cli, tr: tr}
	return cli, scheme, nil
}

func (h *healthChecker) check(host *Host) bool {
	timeout := h.cfg.Timeout.Std()
	if h.cfg.HTTPHealthCheck != nil {
		client, scheme, err := h.clientForHost(host, timeout)
		if err != nil {
			return false
		}

		reqHost := host.Authority
		if h.cfg.HTTPHealthCheck.Host != "" {
			reqHost = h.cfg.HTTPHealthCheck.Host
		}
		targetURL := scheme + "://" + reqHost + h.cfg.HTTPHealthCheck.Path
		req, err := nethttp.NewRequestWithContext(h.ctx, nethttp.MethodGet, targetURL, nil)
		if err != nil {
			return false
		}
		req.Host = reqHost
		resp, err := client.Do(req)
		if err != nil {
			return false
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		return resp.StatusCode >= 200 && resp.StatusCode < 300
	}

	conn, err := (&net.Dialer{Timeout: timeout}).DialContext(h.ctx, "tcp", host.Address)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}
