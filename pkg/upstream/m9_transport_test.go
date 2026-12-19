package upstream

import (
	"context"
	"errors"
	"io"
	nethttp "net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go-voy/pkg/config"
	"go-voy/pkg/stats"
)

func TestM9HTTP2TransportCircuitBreakerAndOutlierDetection(t *testing.T) {
	ts := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		if r.URL.Path == "/slow" {
			time.Sleep(150 * time.Millisecond)
		}
		if r.URL.Path == "/err" {
			w.WriteHeader(nethttp.StatusInternalServerError)
			_, _ = w.Write([]byte("boom"))
			return
		}
		w.WriteHeader(nethttp.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer ts.Close()

	addr := strings.TrimPrefix(ts.URL, "http://")
	reg := stats.NewRegistry()

	// 1. Verify stdlib HTTP/2-capable transport RoundTrip and RoundTripStream.
	h := newHost(addr, addr, 0, 1, nil, PoolConfig{
		ConnectTimeout:        time.Second,
		IdleTimeout:           5 * time.Second,
		MaxConnections:        4,
		MaxRequests:           1,
		EnableHTTP2:           true,
		OutlierConsecutive5xx: 2,
		OutlierBaseEjectTime:  200 * time.Millisecond,
	}, reg.Scope("test."))
	defer h.close()

	req, _ := nethttp.NewRequest(nethttp.MethodGet, "http://"+addr+"/ok", nil)
	resp, err := h.RoundTrip(context.Background(), req)
	if err != nil {
		t.Fatalf("H2 transport RoundTrip failed: %v", err)
	}
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(b) != "ok" {
		t.Fatalf("unexpected body %q", string(b))
	}

	// 2. Verify Circuit Breaker fast-fail (MaxRequests=1).
	slowDone := make(chan error, 1)
	go func() {
		sReq, _ := nethttp.NewRequest(nethttp.MethodGet, "http://"+addr+"/slow", nil)
		r, rErr := h.RoundTrip(context.Background(), sReq)
		if r != nil {
			_ = r.Body.Close()
		}
		slowDone <- rErr
	}()
	time.Sleep(30 * time.Millisecond)
	overflowReq, _ := nethttp.NewRequest(nethttp.MethodGet, "http://"+addr+"/ok", nil)
	if _, err := h.RoundTrip(context.Background(), overflowReq); !errors.Is(err, ErrCircuitBreakerOpen) {
		t.Fatalf("expected ErrCircuitBreakerOpen, got %v", err)
	}
	if err := <-slowDone; err != nil {
		t.Fatalf("slow request failed: %v", err)
	}

	// 3. Verify Passive Outlier Detection after 2 consecutive 500s.
	for i := 0; i < 2; i++ {
		errReq, _ := nethttp.NewRequest(nethttp.MethodGet, "http://"+addr+"/err", nil)
		r, rErr := h.RoundTrip(context.Background(), errReq)
		if rErr != nil {
			t.Fatalf("err request %d: %v", i, rErr)
		}
		_ = r.Body.Close()
	}
	if !h.IsEjected(time.Now()) {
		t.Fatal("expected host to be passively ejected after 2 consecutive 500s")
	}

	// 4. Verify Cluster.PickHost skips ejected host when another healthy host exists.
	c := &Cluster{
		name:  "outlier-test",
		cfg:   config.Cluster{Name: "outlier-test"},
		lb:    NewLoadBalancer("ROUND_ROBIN"),
		hosts: []*Host{h, newHost(addr, addr, 0, 1, nil, PoolConfig{MaxConnections: 2}, reg.Scope("test2."))},
	}
	defer c.hosts[1].close()
	for i := 0; i < 5; i++ {
		picked := c.PickHost(nil)
		if picked != c.hosts[1] {
			t.Fatalf("expected non-ejected host[1], got %v", picked)
		}
	}
}
