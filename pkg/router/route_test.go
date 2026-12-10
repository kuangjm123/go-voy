package router

import (
	"net/http"
	"testing"

	"go-voy/pkg/config"
	voyhttp "go-voy/pkg/http"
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
