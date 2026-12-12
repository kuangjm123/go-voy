package router

import (
	"context"
	"fmt"
	nethttp "net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"go-voy/pkg/config"
	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/stats"
	"go-voy/pkg/streaminfo"
	"go-voy/pkg/upstream"
)

func TestDynamicFactoryWithStats(t *testing.T) {
	handle := NewProviderHandle(nil)
	reg := stats.NewRegistry()
	factory := NewDynamicFactory(upstream.NewManager(reg.Scope("")), handle, reg.Scope("http.test.router."), 0)
	f := factory()
	ctx := &voyhttp.StreamContext{
		Request:  &voyhttp.Request{Method: "GET", Path: "/", Headers: voyhttp.HeaderMap{}},
		Metadata: make(voyhttp.Metadata),
	}
	f.DecodeHeaders(ctx, ctx.Request.Headers, true)
	if ctx.Response == nil || ctx.Response.StatusCode != 503 {
		t.Fatalf("expected 503 warming, got %+v", ctx.Response)
	}
	p, err := NewProvider(&config.RouteConfig{
		Name: "r",
		VirtualHosts: []config.VirtualHost{{
			Name:    "vh",
			Domains: []string{"*"},
			Routes: []config.Route{{
				Name:  "ok",
				Match: config.RouteMatch{Prefix: "/"},
				Route: config.RouteAction{Cluster: "c"},
			}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	handle.Swap(p)
	if m := handle.Get().Match(ctx.Request); m == nil || m.Name != "ok" {
		t.Fatalf("expected match ok, got %+v", m)
	}
}

func TestRouterPropagatesDownstreamCancelNoRetry(t *testing.T) {
	var hits atomic.Int32
	started := make(chan struct{}, 1)
	srv := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		hits.Add(1)
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
		case <-time.After(3 * time.Second):
		}
	}))
	defer srv.Close()

	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	var port uint32
	if _, err := fmt.Sscanf(u.Port(), "%d", &port); err != nil {
		t.Fatal(err)
	}

	reg := stats.NewRegistry()
	cm := upstream.NewManager(reg.Scope(""))
	defer cm.Close()
	if err := cm.AddStatic(config.Cluster{
		Name:           "slow",
		Type:           "STATIC",
		LBPolicy:       "ROUND_ROBIN",
		ConnectTimeout: config.Duration(time.Second),
		LoadAssignment: config.LoadAssignment{
			ClusterName: "slow",
			Endpoints: []config.LocalityEndpoints{{
				LBEndpoints: []config.LBEndpoint{{
					Endpoint: config.Endpoint{
						Address: config.Address{
							SocketAddress: config.SocketAddress{Address: u.Hostname(), PortValue: port},
						},
					},
				}},
			}},
		},
	}); err != nil {
		t.Fatal(err)
	}

	provider, err := NewProvider(&config.RouteConfig{
		Name: "r",
		VirtualHosts: []config.VirtualHost{{
			Name:    "vh",
			Domains: []string{"*"},
			Routes: []config.Route{{
				Name:  "slow",
				Match: config.RouteMatch{Prefix: "/"},
				Route: config.RouteAction{
					Cluster: "slow",
					Timeout: config.Duration(5 * time.Second),
					RetryPolicy: &config.RetryPolicy{
						RetryOn:    "connect-failure,reset,5xx",
						NumRetries: 3,
					},
				},
			}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	factory := NewFactory(cm, provider, reg.Scope("http.test.router."), 5*time.Second)
	f := factory()

	reqCtx, cancel := context.WithCancel(context.Background())
	si := streaminfo.New()
	ctx := &voyhttp.StreamContext{
		Context:    reqCtx,
		Request:    &voyhttp.Request{Method: "GET", Path: "/slow", Headers: voyhttp.HeaderMap{}},
		StreamInfo: si,
		Metadata:   make(voyhttp.Metadata),
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		f.DecodeHeaders(ctx, ctx.Request.Headers, true)
	}()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream never received request")
	}
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("router did not abort promptly on downstream cancel")
	}

	if hits.Load() != 1 {
		t.Fatalf("upstream hits = %d, want 1 (must not retry after downstream cancel)", hits.Load())
	}
	if ctx.Response == nil || ctx.Response.StatusCode != 499 {
		t.Fatalf("response = %+v, want 499", ctx.Response)
	}
	if si.Attempts != 1 {
		t.Fatalf("StreamInfo.Attempts = %d, want 1", si.Attempts)
	}
}
