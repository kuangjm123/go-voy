package decode

import (
	"testing"
	"time"

	clusterv3 "github.com/envoyproxy/go-control-plane/envoy/config/cluster/v3"
	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	endpointv3 "github.com/envoyproxy/go-control-plane/envoy/config/endpoint/v3"
	routev3 "github.com/envoyproxy/go-control-plane/envoy/config/route/v3"
	matcherv3 "github.com/envoyproxy/go-control-plane/envoy/type/matcher/v3"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestDecodeClusterValid(t *testing.T) {
	in := &clusterv3.Cluster{
		Name:                 "backend",
		ClusterDiscoveryType: &clusterv3.Cluster_Type{Type: clusterv3.Cluster_STATIC},
		LbPolicy:             clusterv3.Cluster_LEAST_REQUEST,
		ConnectTimeout:       durationpb.New(2 * time.Second),
		CircuitBreakers: &clusterv3.CircuitBreakers{
			Thresholds: []*clusterv3.CircuitBreakers_Thresholds{{
				MaxConnections: wrapperspb.UInt32(64),
			}},
		},
		LoadAssignment: &endpointv3.ClusterLoadAssignment{
			ClusterName: "backend",
			Endpoints: []*endpointv3.LocalityLbEndpoints{{
				LbEndpoints: []*endpointv3.LbEndpoint{{
					HostIdentifier: &endpointv3.LbEndpoint_Endpoint{
						Endpoint: &endpointv3.Endpoint{
							Address: &corev3.Address{
								Address: &corev3.Address_SocketAddress{
									SocketAddress: &corev3.SocketAddress{
										Address:       "127.0.0.1",
										PortSpecifier: &corev3.SocketAddress_PortValue{PortValue: 8080},
									},
								},
							},
						},
					},
					LoadBalancingWeight: wrapperspb.UInt32(3),
				}},
			}},
		},
		HealthChecks: []*corev3.HealthCheck{{
			Timeout:            durationpb.New(time.Second),
			Interval:           durationpb.New(5 * time.Second),
			UnhealthyThreshold: wrapperspb.UInt32(2),
			HealthyThreshold:   wrapperspb.UInt32(1),
			HealthChecker: &corev3.HealthCheck_HttpHealthCheck_{
				HttpHealthCheck: &corev3.HealthCheck_HttpHealthCheck{Path: "/healthz"},
			},
		}},
	}

	got, err := Cluster(in)
	if err != nil {
		t.Fatalf("Cluster: %v", err)
	}
	if got.Name != "backend" || got.Type != "STATIC" || got.LBPolicy != "LEAST_REQUEST" {
		t.Fatalf("unexpected cluster header: %+v", got)
	}
	if got.MaxConnections != 64 || got.ConnectTimeout.Std() != 2*time.Second {
		t.Fatalf("unexpected pool/timeout: %+v", got)
	}
	ep := got.LoadAssignment.Endpoints[0].LBEndpoints[0]
	if ep.Endpoint.Address.SocketAddress.Address != "127.0.0.1" || ep.Endpoint.Address.SocketAddress.PortValue != 8080 || ep.Weight != 3 {
		t.Fatalf("unexpected endpoint: %+v", ep)
	}
	if len(got.HealthChecks) != 1 || got.HealthChecks[0].HTTPHealthCheck.Path != "/healthz" {
		t.Fatalf("unexpected health checks: %+v", got.HealthChecks)
	}
}

func TestDecodeClusterRejectsInvalid(t *testing.T) {
	cases := []struct {
		name string
		in   *clusterv3.Cluster
	}{
		{
			name: "missing load_assignment",
			in:   &clusterv3.Cluster{Name: "b"},
		},
		{
			name: "original_dst unsupported",
			in: &clusterv3.Cluster{
				Name:                 "b",
				ClusterDiscoveryType: &clusterv3.Cluster_Type{Type: clusterv3.Cluster_ORIGINAL_DST},
				LoadAssignment: &endpointv3.ClusterLoadAssignment{
					Endpoints: []*endpointv3.LocalityLbEndpoints{{
						LbEndpoints: []*endpointv3.LbEndpoint{{
							HostIdentifier: &endpointv3.LbEndpoint_Endpoint{
								Endpoint: &endpointv3.Endpoint{
									Address: &corev3.Address{
										Address: &corev3.Address_SocketAddress{
											SocketAddress: &corev3.SocketAddress{
												Address:       "127.0.0.1",
												PortSpecifier: &corev3.SocketAddress_PortValue{PortValue: 8080},
											},
										},
									},
								},
							},
						}},
					}},
				},
			},
		},
		{
			name: "invalid port",
			in: &clusterv3.Cluster{
				Name: "b",
				LoadAssignment: &endpointv3.ClusterLoadAssignment{
					Endpoints: []*endpointv3.LocalityLbEndpoints{{
						LbEndpoints: []*endpointv3.LbEndpoint{{
							HostIdentifier: &endpointv3.LbEndpoint_Endpoint{
								Endpoint: &endpointv3.Endpoint{
									Address: &corev3.Address{
										Address: &corev3.Address_SocketAddress{
											SocketAddress: &corev3.SocketAddress{
												Address:       "127.0.0.1",
												PortSpecifier: &corev3.SocketAddress_PortValue{PortValue: 70000},
											},
										},
									},
								},
							},
						}},
					}},
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Cluster(tc.in); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestDecodeRouteConfigValidAndInvalid(t *testing.T) {
	valid := &routev3.RouteConfiguration{
		Name: "ai_routes",
		VirtualHosts: []*routev3.VirtualHost{{
			Name:    "vhost",
			Domains: []string{"*"},
			Routes: []*routev3.Route{{
				Name: "chat",
				Match: &routev3.RouteMatch{
					PathSpecifier: &routev3.RouteMatch_Prefix{Prefix: "/v1"},
					Headers: []*routev3.HeaderMatcher{{
						Name: "x-env",
						HeaderMatchSpecifier: &routev3.HeaderMatcher_StringMatch{
							StringMatch: &matcherv3.StringMatcher{
								MatchPattern: &matcherv3.StringMatcher_Exact{Exact: "prod"},
							},
						},
					}},
				},
				Action: &routev3.Route_Route{
					Route: &routev3.RouteAction{
						ClusterSpecifier:     &routev3.RouteAction_Cluster{Cluster: "backend"},
						Timeout:              durationpb.New(5 * time.Second),
						PrefixRewrite:        "/v2",
						HostRewriteSpecifier: &routev3.RouteAction_HostRewriteLiteral{HostRewriteLiteral: "upstream.local"},
						RetryPolicy: &routev3.RetryPolicy{
							RetryOn:       "5xx,connect-failure",
							NumRetries:    wrapperspb.UInt32(2),
							PerTryTimeout: durationpb.New(time.Second),
						},
					},
				},
				RequestHeadersToAdd: []*corev3.HeaderValueOption{{
					Header: &corev3.HeaderValue{Key: "x-added", Value: "1"},
				}},
			}},
		}},
	}

	got, err := RouteConfig(valid)
	if err != nil {
		t.Fatalf("RouteConfig: %v", err)
	}
	r := got.VirtualHosts[0].Routes[0]
	if r.Route.Cluster != "backend" || r.Route.PrefixRewrite != "/v2" || r.Route.HostRewrite != "upstream.local" {
		t.Fatalf("unexpected route action: %+v", r.Route)
	}
	if r.Route.RetryPolicy == nil || r.Route.RetryPolicy.NumRetries != 2 || r.Route.RetryPolicy.PerTryTimeout.Std() != time.Second {
		t.Fatalf("unexpected retry policy: %+v", r.Route.RetryPolicy)
	}
	if r.Route.RequestHeadersToAdd["x-added"] != "1" {
		t.Fatalf("missing request_headers_to_add: %+v", r.Route.RequestHeadersToAdd)
	}

	// Empty cluster must fail (illegal reference).
	bad := &routev3.RouteConfiguration{
		Name: "ai_routes",
		VirtualHosts: []*routev3.VirtualHost{{
			Name:    "vhost",
			Domains: []string{"*"},
			Routes: []*routev3.Route{{
				Name:  "bad",
				Match: &routev3.RouteMatch{PathSpecifier: &routev3.RouteMatch_Prefix{Prefix: "/"}},
				Action: &routev3.Route_Route{
					Route: &routev3.RouteAction{
						ClusterSpecifier: &routev3.RouteAction_Cluster{Cluster: ""},
					},
				},
			}},
		}},
	}
	if _, err := RouteConfig(bad); err == nil {
		t.Fatal("expected error for empty route cluster")
	}

	// Bad regex must fail.
	badRegex := &routev3.RouteConfiguration{
		Name: "ai_routes",
		VirtualHosts: []*routev3.VirtualHost{{
			Name:    "vhost",
			Domains: []string{"*"},
			Routes: []*routev3.Route{{
				Name: "bad_regex",
				Match: &routev3.RouteMatch{
					PathSpecifier: &routev3.RouteMatch_SafeRegex{
						SafeRegex: &matcherv3.RegexMatcher{Regex: "["},
					},
				},
				Action: &routev3.Route_Route{
					Route: &routev3.RouteAction{
						ClusterSpecifier: &routev3.RouteAction_Cluster{Cluster: "backend"},
					},
				},
			}},
		}},
	}
	if _, err := RouteConfig(badRegex); err == nil {
		t.Fatal("expected error for invalid regex")
	}
}

func TestDecodeClusterEDSAndLoadAssignment(t *testing.T) {
	c := &clusterv3.Cluster{
		Name:                 "eds-backend",
		ClusterDiscoveryType: &clusterv3.Cluster_Type{Type: clusterv3.Cluster_EDS},
		EdsClusterConfig: &clusterv3.Cluster_EdsClusterConfig{
			ServiceName: "eds-backend-svc",
		},
	}
	got, err := Cluster(c)
	if err != nil {
		t.Fatalf("Cluster EDS: %v", err)
	}
	if got.Type != "EDS" || got.EDSServiceName != "eds-backend-svc" {
		t.Fatalf("unexpected EDS cluster: %+v", got)
	}

	laMsg := &endpointv3.ClusterLoadAssignment{
		ClusterName: "eds-backend-svc",
		Endpoints: []*endpointv3.LocalityLbEndpoints{{
			LbEndpoints: []*endpointv3.LbEndpoint{{
				HostIdentifier: &endpointv3.LbEndpoint_Endpoint{
					Endpoint: &endpointv3.Endpoint{
						Address: &corev3.Address{
							Address: &corev3.Address_SocketAddress{
								SocketAddress: &corev3.SocketAddress{
									Address:       "10.1.2.3",
									PortSpecifier: &corev3.SocketAddress_PortValue{PortValue: 8443},
								},
							},
						},
					},
				},
			}},
		}},
	}
	la, err := LoadAssignment(laMsg)
	if err != nil {
		t.Fatalf("LoadAssignment: %v", err)
	}
	if la.ClusterName != "eds-backend-svc" || len(la.Endpoints) != 1 || len(la.Endpoints[0].LBEndpoints) != 1 {
		t.Fatalf("unexpected LoadAssignment: %+v", la)
	}
}
