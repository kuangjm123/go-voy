package upstream

import (
	"context"
	"crypto/tls"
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
	stopCh      chan struct{}
	wg          sync.WaitGroup
	client      *nethttp.Client

	mu     sync.Mutex
	states map[*Host]*hostHealthState
}

func newHealthChecker(cluster *Cluster, cfg config.HealthCheck, tlsProvider TLSConfigProvider, hosts []*Host) *healthChecker {
	states := make(map[*Host]*hostHealthState, len(hosts))
	for _, host := range hosts {
		states[host] = &hostHealthState{}
	}
	return &healthChecker{
		cluster:     cluster,
		cfg:         cfg,
		tlsProvider: tlsProvider,
		hosts:       append([]*Host(nil), hosts...),
		stopCh:      make(chan struct{}),
		client:      &nethttp.Client{Timeout: cfg.Timeout.Std()},
		states:      states,
	}
}

func (h *healthChecker) start() {
	for _, host := range h.hosts {
		h.wg.Add(1)
		go h.loop(host)
	}
}

func (h *healthChecker) stop() {
	close(h.stopCh)
	h.wg.Wait()
}

func (h *healthChecker) loop(host *Host) {
	defer h.wg.Done()
	h.runCheck(host)

	ticker := time.NewTicker(h.cfg.Interval.Std())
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

func (h *healthChecker) check(host *Host) bool {
	timeout := h.cfg.Timeout.Std()
	if h.cfg.HTTPHealthCheck != nil {
		scheme := "http"
		client := h.client
		if h.tlsProvider != nil {
			scheme = "https"
			tlsCfg, _, err := h.tlsProvider()
			if err != nil {
				return false
			}
			cloned := tlsCfg.Clone()
			if cloned.MinVersion == 0 {
				cloned.MinVersion = tls.VersionTLS12
			}
			if cloned.ServerName == "" {
				cloned.ServerName = host.OriginalHost
			}
			tr := &nethttp.Transport{
				TLSClientConfig: cloned,
				DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
					return (&net.Dialer{Timeout: timeout}).DialContext(ctx, network, host.Address)
				},
			}
			defer tr.CloseIdleConnections()
			client = &nethttp.Client{Timeout: timeout, Transport: tr}
		}

		reqHost := host.Authority
		if h.cfg.HTTPHealthCheck.Host != "" {
			reqHost = h.cfg.HTTPHealthCheck.Host
		}
		targetURL := scheme + "://" + reqHost + h.cfg.HTTPHealthCheck.Path
		req, err := nethttp.NewRequest(nethttp.MethodGet, targetURL, nil)
		if err != nil {
			return false
		}
		req.Host = reqHost
		resp, err := client.Do(req)
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode >= 200 && resp.StatusCode < 300
	}

	conn, err := net.DialTimeout("tcp", host.Address, timeout)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}
