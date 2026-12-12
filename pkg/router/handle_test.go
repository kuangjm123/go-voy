package router

import (
	"testing"

	"go-voy/pkg/config"
	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/stats"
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
