package router

import (
	"net/http"
	"testing"

	"go-voy/pkg/config"
	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/stats"
	"go-voy/pkg/upstream"
)

func TestProviderMatch(t *testing.T) {
	cfg := &config.RouteConfig{
		VirtualHosts: []config.VirtualHost{
			{
				Name:    "example",
				Domains: []string{"*.example.com", "api.test"},
				Routes: []config.Route{
					{
						Name: "v1",
						Match: config.RouteMatch{
							Prefix: "/v1",
							Headers: []config.HeaderMatcher{
								{Name: "X-Env", ExactMatch: "prod"},
							},
						},
						Route: config.RouteAction{Cluster: "backend"},
					},
					{
						Name:  "fallback",
						Match: config.RouteMatch{Prefix: "/"},
						Route: config.RouteAction{Cluster: "backend"},
					},
				},
			},
		},
	}
	provider, err := NewProvider(cfg)
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}

	req := &voyhttp.Request{
		Host:    "app.example.com:8080",
		Path:    "/v1/users?limit=10",
		Headers: voyhttp.HeaderMap{"X-Env": []string{"prod"}},
	}
	route := provider.Match(req)
	if route == nil || route.Name != "v1" {
		t.Fatalf("expected v1, got %+v", route)
	}

	req.Headers.Set("X-Env", "dev")
	route = provider.Match(req)
	if route == nil || route.Name != "fallback" {
		t.Fatalf("expected fallback, got %+v", route)
	}

	req.Host = "other.test"
	if route = provider.Match(req); route != nil {
		t.Fatalf("expected no match, got %+v", route)
	}
}

func TestBuildUpstreamRequest(t *testing.T) {
	req := &voyhttp.Request{
		Method:     "GET",
		Host:       "app.example.com",
		Path:       "/v1/users?limit=10",
		Headers:    voyhttp.HeaderMap{"Connection": []string{"keep-alive"}},
		RemoteAddr: "192.0.2.10:54321",
	}
	route := &Route{
		PrefixRewrite:       "/v2",
		match:               routeMatch{prefix: "/v1"},
		RequestHeadersToAdd: map[string]string{"X-Added": "yes"},
	}
	out, err := buildUpstreamRequest(req, route, &upstream.Host{Address: "10.0.0.1:8080"}, 2)
	if err != nil {
		t.Fatalf("buildUpstreamRequest: %v", err)
	}
	if out.URL.Path != "/v2/users" || out.URL.RawQuery != "limit=10" {
		t.Fatalf("unexpected URL: %+v", out.URL)
	}
	if out.Host != "app.example.com" {
		t.Fatalf("unexpected host: %q", out.Host)
	}
	if out.Header.Get("X-Forwarded-For") != "192.0.2.10" {
		t.Fatalf("unexpected xff: %q", out.Header.Get("X-Forwarded-For"))
	}
	if out.Header.Get("X-Envoy-Attempt-Count") != "2" {
		t.Fatalf("unexpected attempt count: %q", out.Header.Get("X-Envoy-Attempt-Count"))
	}
	if out.Header.Get("X-Added") != "yes" {
		t.Fatalf("request header mutation missing")
	}
	if out.Header.Get("Connection") != "" {
		t.Fatalf("hop-by-hop header was not removed")
	}
}

func TestRemoveHopByHopHeaders(t *testing.T) {
	h := http.Header{"Connection": []string{"X-Remove"}, "X-Remove": []string{"1"}, "Keep": []string{"2"}}
	voyhttp.RemoveHopByHop(h)
	if h.Get("X-Remove") != "" || h.Get("Connection") != "" {
		t.Fatalf("hop-by-hop headers not removed: %v", h)
	}
	if h.Get("Keep") != "2" {
		t.Fatalf("end-to-end header removed: %v", h)
	}
}

type stubSnapshotView struct {
	routes   map[string]*Provider
	clusters map[string]*upstream.Cluster
}

func (s *stubSnapshotView) RouteProvider(name string) *Provider    { return s.routes[name] }
func (s *stubSnapshotView) Cluster(name string) *upstream.Cluster  { return s.clusters[name] }

func TestBundleFactoryWarmingAndMatch(t *testing.T) {
	reg := stats.NewRegistry()
	factory := NewBundleFactory("r", reg.Scope("http.test.router."), 0)

	// Before any route config is loaded, requests get 503 warming (not 404).
	f := factory()
	ctx := &voyhttp.StreamContext{
		Request:  &voyhttp.Request{Method: "GET", Path: "/hello", Host: "example.com", Headers: voyhttp.HeaderMap{}},
		Metadata: make(voyhttp.Metadata),
	}
	if status := f.DecodeHeaders(ctx, ctx.Request.Headers, true); status != voyhttp.StopIterationHeaders {
		t.Fatalf("expected StopIterationHeaders while warming, got %v", status)
	}
	if ctx.Response == nil || ctx.Response.StatusCode != 503 {
		t.Fatalf("expected 503 warming response, got %+v", ctx.Response)
	}

	// Attach a compiled Provider via ConfigSnapshotView and verify DecodeHeaders matches.
	p1, err := NewProvider(&config.RouteConfig{
		Name: "r",
		VirtualHosts: []config.VirtualHost{{
			Name:    "vh",
			Domains: []string{"*"},
			Routes: []config.Route{{
				Name:  "v1",
				Match: config.RouteMatch{Prefix: "/v1"},
				Route: config.RouteAction{Cluster: "c1"},
			}},
		}},
	})
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}

	f2 := factory()
	ctx2 := &voyhttp.StreamContext{
		Request:        &voyhttp.Request{Method: "POST", Path: "/v1/a", Host: "example.com", Headers: voyhttp.HeaderMap{}},
		ConfigSnapshot: &stubSnapshotView{routes: map[string]*Provider{"r": p1}},
		Metadata:       make(voyhttp.Metadata),
	}
	if status := f2.DecodeHeaders(ctx2, ctx2.Request.Headers, false); status != voyhttp.ContinueHeaders {
		t.Fatalf("expected ContinueHeaders after snapshot attached, got %v", status)
	}
	if ctx2.RouteMeta == nil || ctx2.RouteMeta.Cluster != "c1" {
		t.Fatalf("expected c1 after snapshot attached, got %+v", ctx2.RouteMeta)
	}
}
