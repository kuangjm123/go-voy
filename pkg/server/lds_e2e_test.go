package server

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	clusterv3 "github.com/envoyproxy/go-control-plane/envoy/config/cluster/v3"
	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	endpointv3 "github.com/envoyproxy/go-control-plane/envoy/config/endpoint/v3"
	listenerv3 "github.com/envoyproxy/go-control-plane/envoy/config/listener/v3"
	routev3 "github.com/envoyproxy/go-control-plane/envoy/config/route/v3"
	hcmv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/network/http_connection_manager/v3"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/anypb"

	"go-voy/pkg/config"
	"go-voy/pkg/xds"
	"go-voy/pkg/xds/ads/fake"
)

func reserveFreePort(t *testing.T) uint32 {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserveFreePort: %v", err)
	}
	port := uint32(ln.Addr().(*net.TCPAddr).Port)
	_ = ln.Close()
	return port
}

func makeLDSListener(t *testing.T, name string, port uint32, routeConfigName string) *listenerv3.Listener {
	t.Helper()
	hcmCfg := &hcmv3.HttpConnectionManager{
		StatPrefix: name,
		ServerName: "go-voy-lds",
		RouteSpecifier: &hcmv3.HttpConnectionManager_Rds{
			Rds: &hcmv3.Rds{
				RouteConfigName: routeConfigName,
				ConfigSource:    &corev3.ConfigSource{ConfigSourceSpecifier: &corev3.ConfigSource_Ads{Ads: &corev3.AggregatedConfigSource{}}},
			},
		},
		HttpFilters: []*hcmv3.HttpFilter{
			{Name: "envoy.filters.http.router"},
		},
	}
	hcmAny, err := anypb.New(hcmCfg)
	if err != nil {
		t.Fatalf("marshal hcm: %v", err)
	}
	return &listenerv3.Listener{
		Name: name,
		Address: &corev3.Address{
			Address: &corev3.Address_SocketAddress{
				SocketAddress: &corev3.SocketAddress{
					Address:       "127.0.0.1",
					PortSpecifier: &corev3.SocketAddress_PortValue{PortValue: port},
				},
			},
		},
		FilterChains: []*listenerv3.FilterChain{{
			Name: "default",
			Filters: []*listenerv3.Filter{{
				Name:       "envoy.filters.network.http_connection_manager",
				ConfigType: &listenerv3.Filter_TypedConfig{TypedConfig: hcmAny},
			}},
		}},
	}
}

func TestDynamicLDSZeroStaticListenersHotPortSwitchAndRemoval(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("hello-from-lds-backend"))
	}))
	defer backend.Close()
	bHost, bPortStr, _ := net.SplitHostPort(backend.Listener.Addr().String())
	bPort, _ := strconv.Atoi(bPortStr)

	adsSrv := fake.New(t)

	// Zero static listeners — fully driven by control-plane LDS + RDS + CDS.
	boot := &config.Bootstrap{
		Node:  config.Node{ID: "lds-node-1", Cluster: "lds-cluster"},
		Admin: config.Admin{Address: "127.0.0.1:0"},
		Istio: config.IstioConfig{
			ADS: &config.ADSConfig{
				Address:             "127.0.0.1:18010",
				Insecure:            true,
				EnableLDS:           true,
				RequiredTypes:       []string{"CDS", "LDS", "RDS"},
				InitialFetchTimeout: config.Duration(5 * time.Second),
				BackoffBase:         config.Duration(20 * time.Millisecond),
				BackoffMax:          config.Duration(100 * time.Millisecond),
			},
		},
	}
	boot.ApplyDefaults()

	srv, err := New(boot, WithADSDialOptions(grpc.WithContextDialer(adsSrv.Dialer())))
	if err != nil {
		t.Fatalf("server.New with zero static listeners: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("server.Start: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	adsSrv.WaitStreamCount(t, 1)

	// Push CDS cluster pointing to backend.
	cl := &clusterv3.Cluster{
		Name:                 "demo_backend",
		ClusterDiscoveryType: &clusterv3.Cluster_Type{Type: clusterv3.Cluster_STATIC},
		LoadAssignment: &endpointv3.ClusterLoadAssignment{
			ClusterName: "demo_backend",
			Endpoints: []*endpointv3.LocalityLbEndpoints{{
				LbEndpoints: []*endpointv3.LbEndpoint{{
					HostIdentifier: &endpointv3.LbEndpoint_Endpoint{
						Endpoint: &endpointv3.Endpoint{
							Address: &corev3.Address{
								Address: &corev3.Address_SocketAddress{
									SocketAddress: &corev3.SocketAddress{
										Address:       bHost,
										PortSpecifier: &corev3.SocketAddress_PortValue{PortValue: uint32(bPort)},
									},
								},
							},
						},
					},
				}},
			}},
		},
	}
	adsSrv.Push(xds.ClusterType, "v1", cl)

	// Push LDS listener on portA referencing dynamic RDS route "lds_routes".
	portA := reserveFreePort(t)
	adsSrv.Push(xds.ListenerType, "v1", makeLDSListener(t, "dyn_http", portA, "lds_routes"))

	// Push RDS route config "lds_routes".
	rc := &routev3.RouteConfiguration{
		Name: "lds_routes",
		VirtualHosts: []*routev3.VirtualHost{{
			Name:    "default",
			Domains: []string{"*"},
			Routes: []*routev3.Route{{
				Match: &routev3.RouteMatch{
					PathSpecifier: &routev3.RouteMatch_Prefix{Prefix: "/"},
				},
				Action: &routev3.Route_Route{
					Route: &routev3.RouteAction{
						ClusterSpecifier: &routev3.RouteAction_Cluster{Cluster: "demo_backend"},
					},
				},
			}},
		}},
	}
	adsSrv.Push(xds.RouteType, "v1", rc)

	// Wait until portA proxies successfully.
	waitHTTPBody := func(port uint32, want string) {
		t.Helper()
		deadline := time.Now().Add(4 * time.Second)
		client := &http.Client{Timeout: 500 * time.Millisecond}
		for time.Now().Before(deadline) {
			resp, err := client.Get(fmt.Sprintf("http://127.0.0.1:%d/ping", port))
			if err == nil {
				body, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode == http.StatusOK && string(body) == want {
					return
				}
			}
			time.Sleep(30 * time.Millisecond)
		}
		t.Fatalf("port %d did not serve expected body %q within timeout", port, want)
	}
	waitHTTPBody(portA, "hello-from-lds-backend")

	// Hot-switch the same listener to portB (Make-Before-Break).
	portB := reserveFreePort(t)
	adsSrv.Push(xds.ListenerType, "v2", makeLDSListener(t, "dyn_http", portB, "lds_routes"))
	waitHTTPBody(portB, "hello-from-lds-backend")

	// Remove all dynamic listeners via empty LDS snapshot.
	adsSrv.Push(xds.ListenerType, "v3")
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if len(srv.listeners.Snapshot()) == 0 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if snaps := srv.listeners.Snapshot(); len(snaps) != 0 {
		t.Fatalf("expected 0 dynamic listeners after empty LDS push, got %+v", snaps)
	}
}
