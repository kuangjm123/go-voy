package upstream

import (
	"bufio"
	"context"
	"io"
	"net"
	nethttp "net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"go-voy/pkg/config"
	"go-voy/pkg/stats"
)

func hostPortOfServer(t *testing.T, srv *httptest.Server) (string, uint32) {
	t.Helper()
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	h, p, err := net.SplitHostPort(u.Host)
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	port, err := strconv.Atoi(p)
	if err != nil {
		t.Fatalf("atoi port: %v", err)
	}
	return h, uint32(port)
}

func makeEndpointConfig(clusterName, addr string, port uint32) config.LoadAssignment {
	if addr == "" {
		return config.LoadAssignment{ClusterName: clusterName}
	}
	return config.LoadAssignment{
		ClusterName: clusterName,
		Endpoints: []config.LocalityEndpoints{{
			LBEndpoints: []config.LBEndpoint{{
				Endpoint: config.Endpoint{
					Address: config.Address{
						SocketAddress: config.SocketAddress{Address: addr, PortValue: port},
					},
				},
			}},
		}},
	}
}

func TestClusterUpdateHostsReusesUnchangedAndScalesZero(t *testing.T) {
	reg := stats.NewRegistry()
	c, err := NewCluster(config.Cluster{
		Name:           "eds-cluster",
		Type:           "EDS",
		EDSServiceName: "eds-svc",
		LBPolicy:       "ROUND_ROBIN",
		ConnectTimeout: config.Duration(time.Second),
		IdleTimeout:    config.Duration(30 * time.Second),
		MaxConnections: 4,
	}, reg.Scope(""))
	if err != nil {
		t.Fatalf("NewCluster EDS: %v", err)
	}
	defer c.Close()

	if c.PickHost(&LBContext{}) != nil {
		t.Fatal("expected nil PickHost before EDS update")
	}

	srvA := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		_, _ = w.Write([]byte("A"))
	}))
	defer srvA.Close()
	hostA, portA := hostPortOfServer(t, srvA)

	srvB := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		_, _ = w.Write([]byte("B"))
	}))
	defer srvB.Close()
	hostB, portB := hostPortOfServer(t, srvB)

	if err := c.UpdateHosts(makeEndpointConfig("eds-svc", hostA, portA)); err != nil {
		t.Fatalf("UpdateHosts v1: %v", err)
	}
	picked1 := c.PickHost(&LBContext{})
	if picked1 == nil {
		t.Fatal("expected hostA after EDS v1")
	}

	// Update keeping hostA and adding hostB -> hostA pointer must be reused.
	la2 := config.LoadAssignment{
		ClusterName: "eds-svc",
		Endpoints: []config.LocalityEndpoints{{
			LBEndpoints: []config.LBEndpoint{
				{Endpoint: config.Endpoint{Address: config.Address{SocketAddress: config.SocketAddress{Address: hostA, PortValue: portA}}}},
				{Endpoint: config.Endpoint{Address: config.Address{SocketAddress: config.SocketAddress{Address: hostB, PortValue: portB}}}},
			},
		}},
	}
	if err := c.UpdateHosts(la2); err != nil {
		t.Fatalf("UpdateHosts v2: %v", err)
	}
	c.mu.RLock()
	if len(c.hosts) != 2 || c.hosts[0] != picked1 {
		c.mu.RUnlock()
		t.Fatalf("expected unchanged hostA to be reused across UpdateHosts")
	}
	c.mu.RUnlock()

	// Scale to zero.
	if err := c.UpdateHosts(makeEndpointConfig("eds-svc", "", 0)); err != nil {
		t.Fatalf("UpdateHosts scale-to-zero: %v", err)
	}
	if c.PickHost(&LBContext{}) != nil {
		t.Fatal("expected nil PickHost after scale-to-zero")
	}
}

func TestHostRoundTripStreamEOFReuseAndCancelClose(t *testing.T) {
	srv := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(nethttp.Flusher)
		_, _ = w.Write([]byte("data: one\n\n"))
		flusher.Flush()
		if r.URL.Path == "/slow" {
			select {
			case <-r.Context().Done():
				return
			case <-time.After(3 * time.Second):
			}
		}
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
		flusher.Flush()
	}))
	defer srv.Close()

	u, _ := url.Parse(srv.URL)
	reg := stats.NewRegistry()
	h := newHost(u.Host, u.Hostname(), 80, 1, nil, PoolConfig{
		ConnectTimeout: time.Second,
		IdleTimeout:    10 * time.Second,
		MaxConnections: 1,
	}, reg.Scope("host."))
	defer h.close()

	// 1. Complete stream -> connection must be returned as idle & reused on next call.
	req1, _ := nethttp.NewRequest(nethttp.MethodPost, "http://"+u.Host+"/fast", strings.NewReader("{}"))
	resp1, err := h.RoundTripStream(context.Background(), req1, time.Second)
	if err != nil {
		t.Fatalf("RoundTripStream #1: %v", err)
	}
	body1, err := io.ReadAll(resp1.Body)
	_ = resp1.Body.Close()
	if err != nil || !strings.Contains(string(body1), "[DONE]") {
		t.Fatalf("stream #1 body=%q err=%v", body1, err)
	}
	h.pool.mu.Lock()
	idleAfterClean := len(h.pool.idle)
	openAfterClean := h.pool.open
	h.pool.mu.Unlock()
	if idleAfterClean != 1 || openAfterClean != 1 {
		t.Fatalf("expected clean EOF stream to return conn to pool: idle=%d open=%d", idleAfterClean, openAfterClean)
	}

	// 2. Canceled mid-stream -> connection MUST NOT be reused (must be closed, open=0).
	ctx2, cancel2 := context.WithCancel(context.Background())
	req2, _ := nethttp.NewRequest(nethttp.MethodPost, "http://"+u.Host+"/slow", strings.NewReader("{}"))
	resp2, err := h.RoundTripStream(ctx2, req2, time.Second)
	if err != nil {
		t.Fatalf("RoundTripStream #2: %v", err)
	}
	rd := bufio.NewReader(resp2.Body)
	line, err := rd.ReadString('\n')
	if err != nil || !strings.Contains(line, "one") {
		t.Fatalf("expected first SSE line before cancel, got %q err=%v", line, err)
	}
	cancel2()
	_, _ = io.ReadAll(rd)
	_ = resp2.Body.Close()

	h.pool.mu.Lock()
	idleAfterCancel := len(h.pool.idle)
	openAfterCancel := h.pool.open
	h.pool.mu.Unlock()
	if idleAfterCancel != 0 || openAfterCancel != 0 {
		t.Fatalf("canceled stream connection must be closed, not pooled: idle=%d open=%d", idleAfterCancel, openAfterCancel)
	}
}
