package server_test

import (
	"context"
	"fmt"
	"io"
	"net"
	nethttp "net/http"
	"net/http/httptest"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/durationpb"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/config"
	"go-voy/pkg/server"
	"go-voy/pkg/xds"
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

func TestDynamicLDSZeroStaticListenersHotPortSwitchAndRemoval(t *testing.T) {
	backend := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		_, _ = w.Write([]byte("hello-from-delta-lds"))
	}))
	defer backend.Close()
	bHost, bPort := hostPort(t, backend.URL)

	deltaSrv := newDeltaTestServer(t)

	boot := &config.Bootstrap{
		Node:  config.Node{ID: "lds-node-1", Cluster: "lds-cluster"},
		Admin: config.Admin{Address: "127.0.0.1:0"},
		Istio: config.IstioConfig{
			ADS: &config.ADSConfig{
				Address:             "127.0.0.1:18010",
				Insecure:            true,
				EnableLDS:           true,
				InitialFetchTimeout: config.Duration(5 * time.Second),
				BackoffBase:         config.Duration(10 * time.Millisecond),
				BackoffMax:          config.Duration(100 * time.Millisecond),
			},
		},
	}
	boot.ApplyDefaults()

	srv, err := server.New(boot, server.WithADSDialOptions(grpc.WithContextDialer(deltaSrv.Dialer())))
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

	deltaSrv.WaitStreamCount(t, 1)

	portA := reserveFreePort(t)
	enableAI := false
	n1 := deltaSrv.Push(t, []*aigwv1.Resource{
		{
			Key: xds.ClusterKey("demo_backend"),
			Kind: &aigwv1.Resource_Cluster{Cluster: &aigwv1.ClusterResource{
				Name:            "demo_backend",
				DiscoveryType:   "STATIC",
				ConnectTimeout:  durationpb.New(time.Second),
				StaticEndpoints: []*aigwv1.SocketEndpoint{{Address: bHost, Port: bPort, Weight: 1, Enabled: true}},
			}},
		},
		{
			Key: xds.RouteKey("lds_routes", "default", "catch_all"),
			Kind: &aigwv1.Resource_Route{Route: &aigwv1.RouteResource{
				Name:            "catch_all",
				RouteConfigName: "lds_routes",
				VhostName:       "default",
				Domains:         []string{"*"},
				Match:           &aigwv1.RouteMatch{Prefix: "/"},
				Cluster:         "demo_backend",
			}},
		},
		{
			Key: xds.ListenerKey("dyn_http"),
			Kind: &aigwv1.Resource_Listener{Listener: &aigwv1.ListenerResource{
				Name:            "dyn_http",
				Address:         "127.0.0.1",
				Port:            portA,
				Protocol:        "HTTP",
				RouteConfigName: "lds_routes",
				EnableAiGateway: &enableAI,
			}},
		},
	}, nil)
	deltaSrv.WaitACK(t, n1)

	waitPortOK := func(port uint32) {
		t.Helper()
		cli := &nethttp.Client{Timeout: 500 * time.Millisecond}
		waitUntil(t, 5*time.Second, fmt.Sprintf("port %d", port), func() bool {
			resp, err := cli.Get(fmt.Sprintf("http://127.0.0.1:%d/ping", port))
			if err != nil {
				return false
			}
			b, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			return resp.StatusCode == 200 && string(b) == "hello-from-delta-lds"
		})
	}

	waitPortOK(portA)

	// Hot-switch listener port to portB.
	portB := reserveFreePort(t)
	n2 := deltaSrv.Push(t, []*aigwv1.Resource{
		{
			Key: xds.ListenerKey("dyn_http"),
			Kind: &aigwv1.Resource_Listener{Listener: &aigwv1.ListenerResource{
				Name:            "dyn_http",
				Address:         "127.0.0.1",
				Port:            portB,
				Protocol:        "HTTP",
				RouteConfigName: "lds_routes",
				EnableAiGateway: &enableAI,
			}},
		},
	}, nil)
	deltaSrv.WaitACK(t, n2)
	waitPortOK(portB)

	// Remove dynamic listener and verify portB stops accepting new connections.
	n3 := deltaSrv.Push(t, nil, []string{xds.ListenerKey("dyn_http")})
	deltaSrv.WaitACK(t, n3)

	waitUntil(t, 3*time.Second, "portB closed", func() bool {
		conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", portB), 100*time.Millisecond)
		if err != nil {
			return true
		}
		_ = conn.Close()
		return false
	})
}
