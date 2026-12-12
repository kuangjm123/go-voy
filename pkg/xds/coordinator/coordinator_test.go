package coordinator

import (
	"testing"

	clusterv3 "github.com/envoyproxy/go-control-plane/envoy/config/cluster/v3"
	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	endpointv3 "github.com/envoyproxy/go-control-plane/envoy/config/endpoint/v3"
	routev3 "github.com/envoyproxy/go-control-plane/envoy/config/route/v3"

	"go-voy/pkg/config"
	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/router"
	"go-voy/pkg/stats"
	"go-voy/pkg/upstream"
	"go-voy/pkg/xds"
	"go-voy/pkg/xds/ads"
)

func pbCluster(name, ip string, port uint32) *clusterv3.Cluster {
	return &clusterv3.Cluster{
		Name: name,
		LoadAssignment: &endpointv3.ClusterLoadAssignment{
			ClusterName: name,
			Endpoints: []*endpointv3.LocalityLbEndpoints{{
				LbEndpoints: []*endpointv3.LbEndpoint{{
					HostIdentifier: &endpointv3.LbEndpoint_Endpoint{
						Endpoint: &endpointv3.Endpoint{
							Address: &corev3.Address{
								Address: &corev3.Address_SocketAddress{
									SocketAddress: &corev3.SocketAddress{
										Address:       ip,
										PortSpecifier: &corev3.SocketAddress_PortValue{PortValue: port},
									},
								},
							},
						},
					},
				}},
			}},
		},
	}
}

func pbRoute(name, prefix, cluster string) *routev3.RouteConfiguration {
	return &routev3.RouteConfiguration{
		Name: name,
		VirtualHosts: []*routev3.VirtualHost{{
			Name:    "vhost",
			Domains: []string{"*"},
			Routes: []*routev3.Route{{
				Name:  prefix,
				Match: &routev3.RouteMatch{PathSpecifier: &routev3.RouteMatch_Prefix{Prefix: prefix}},
				Action: &routev3.Route_Route{
					Route: &routev3.RouteAction{
						ClusterSpecifier: &routev3.RouteAction_Cluster{Cluster: cluster},
					},
				},
			}},
		}},
	}
}

func TestCoordinatorWarmingAndLastKnownGood(t *testing.T) {
	cm := upstream.NewManager(stats.NewRegistry().Scope(""))
	defer cm.Close()

	if err := cm.AddStatic(config.Cluster{
		Name:     "static_backend",
		Type:     "STATIC",
		LBPolicy: "ROUND_ROBIN",
		LoadAssignment: config.LoadAssignment{
			ClusterName: "static_backend",
			Endpoints: []config.LocalityEndpoints{{
				LBEndpoints: []config.LBEndpoint{{
					Endpoint: config.Endpoint{
						Address: config.Address{
							SocketAddress: config.SocketAddress{Address: "127.0.0.1", PortValue: 9000},
						},
					},
				}},
			}},
		},
	}); err != nil {
		t.Fatalf("AddStatic: %v", err)
	}

	warmingState := map[xds.TypeURL]bool{}
	handle := router.NewProviderHandle(nil)
	coord := New(cm, map[string]*router.ProviderHandle{"ai_routes": handle}, func(t xds.TypeURL, w bool) {
		warmingState[t] = w
	})

	// Apply CDS v1 (c1) + RDS v1 (c1).
	if err := coord.Apply(xds.ClusterType, "v1", []ads.Resource{
		{Name: "c1", Message: pbCluster("c1", "127.0.0.1", 8081)},
	}); err != nil {
		t.Fatalf("Apply CDS v1: %v", err)
	}
	if err := coord.Apply(xds.RouteType, "v1", []ads.Resource{
		{Name: "ai_routes", Message: pbRoute("ai_routes", "/v1", "c1")},
	}); err != nil {
		t.Fatalf("Apply RDS v1: %v", err)
	}
	if warmingState[xds.RouteType] {
		t.Fatal("RDS should not be warming once c1 exists")
	}
	if m := handle.Get().Match(&voyhttp.Request{Path: "/v1/chat"}); m == nil || m.Cluster != "c1" {
		t.Fatalf("expected match c1, got %+v", m)
	}

	// Push RDS v2 referencing c2 before c2 arrives in CDS -> RDS enters warming,
	// and active route handle STILL serves v1 (/v1 -> c1).
	if err := coord.Apply(xds.RouteType, "v2", []ads.Resource{
		{Name: "ai_routes", Message: pbRoute("ai_routes", "/v2", "c2")},
	}); err != nil {
		t.Fatalf("Apply RDS v2: %v", err)
	}
	if !warmingState[xds.RouteType] {
		t.Fatal("expected RDS warming while c2 is missing")
	}
	if m := handle.Get().Match(&voyhttp.Request{Path: "/v1/chat"}); m == nil || m.Cluster != "c1" {
		t.Fatalf("old route should still serve while warming, got %+v", m)
	}
	if m := handle.Get().Match(&voyhttp.Request{Path: "/v2/chat"}); m != nil {
		t.Fatalf("warming route should not be active yet, got %+v", m)
	}

	// Push CDS v2 adding c2 -> staged RDS v2 activates automatically, static_backend preserved.
	if err := coord.Apply(xds.ClusterType, "v2", []ads.Resource{
		{Name: "c1", Message: pbCluster("c1", "127.0.0.1", 8081)},
		{Name: "c2", Message: pbCluster("c2", "127.0.0.1", 8082)},
	}); err != nil {
		t.Fatalf("Apply CDS v2: %v", err)
	}
	if warmingState[xds.RouteType] {
		t.Fatal("expected RDS warming to clear after c2 arrived")
	}
	if m := handle.Get().Match(&voyhttp.Request{Path: "/v2/chat"}); m == nil || m.Cluster != "c2" {
		t.Fatalf("expected v2 route c2 after warming resolved, got %+v", m)
	}
	if cm.Get("static_backend") == nil {
		t.Fatal("static_backend was deleted by CDS update")
	}

	// Illegal CDS trying to overwrite static_backend -> returns error (NACK), active untouched.
	if err := coord.Apply(xds.ClusterType, "v3", []ads.Resource{
		{Name: "static_backend", Message: pbCluster("static_backend", "127.0.0.1", 9999)},
	}); err == nil {
		t.Fatal("expected error when CDS tries to overwrite static cluster")
	}
	if cm.Get("c2") == nil {
		t.Fatal("c2 was lost after NACKed CDS")
	}

	// Illegal RDS (empty cluster) -> returns error (NACK), active route v2 untouched.
	if err := coord.Apply(xds.RouteType, "v3", []ads.Resource{
		{Name: "ai_routes", Message: pbRoute("ai_routes", "/bad", "")},
	}); err == nil {
		t.Fatal("expected error for empty cluster in RDS")
	}
	if m := handle.Get().Match(&voyhttp.Request{Path: "/v2/chat"}); m == nil || m.Cluster != "c2" {
		t.Fatalf("active route should stay intact after NACK, got %+v", m)
	}
}
