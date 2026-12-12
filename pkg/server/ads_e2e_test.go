package server_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	nethttp "net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	clusterv3 "github.com/envoyproxy/go-control-plane/envoy/config/cluster/v3"
	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	endpointv3 "github.com/envoyproxy/go-control-plane/envoy/config/endpoint/v3"
	routev3 "github.com/envoyproxy/go-control-plane/envoy/config/route/v3"
	discoveryv3 "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	gcptypes "github.com/envoyproxy/go-control-plane/pkg/cache/types"
	gcpcache "github.com/envoyproxy/go-control-plane/pkg/cache/v3"
	gcplog "github.com/envoyproxy/go-control-plane/pkg/log"
	resourcev3 "github.com/envoyproxy/go-control-plane/pkg/resource/v3"
	serverv3 "github.com/envoyproxy/go-control-plane/pkg/server/v3"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"go-voy/pkg/config"
	"go-voy/pkg/server"
	"go-voy/pkg/xds"
	"go-voy/pkg/xds/ads/fake"
)

func freeTCPAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("freeTCPAddr: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func hostPort(t *testing.T, serverURL string) (string, uint32) {
	t.Helper()
	u, err := url.Parse(serverURL)
	if err != nil {
		t.Fatalf("parse url %q: %v", serverURL, err)
	}
	var port uint32
	if _, err := fmt.Sscanf(u.Port(), "%d", &port); err != nil {
		t.Fatalf("parse port %q: %v", u.Port(), err)
	}
	return u.Hostname(), port
}

func cdsCluster(name, ip string, port uint32) *clusterv3.Cluster {
	return &clusterv3.Cluster{
		Name:                 name,
		ClusterDiscoveryType: &clusterv3.Cluster_Type{Type: clusterv3.Cluster_STATIC},
		ConnectTimeout:       durationpb.New(time.Second),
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

func rdsRouteConfig(name, prefix, cluster string, timeout time.Duration, retryOn string, retries uint32) *routev3.RouteConfiguration {
	var rp *routev3.RetryPolicy
	if retryOn != "" || retries > 0 {
		rp = &routev3.RetryPolicy{
			RetryOn:    retryOn,
			NumRetries: wrapperspb.UInt32(retries),
		}
	}
	return &routev3.RouteConfiguration{
		Name: name,
		VirtualHosts: []*routev3.VirtualHost{{
			Name:    "default",
			Domains: []string{"*"},
			Routes: []*routev3.Route{{
				Name:  "route-" + prefix,
				Match: &routev3.RouteMatch{PathSpecifier: &routev3.RouteMatch_Prefix{Prefix: prefix}},
				Action: &routev3.Route_Route{
					Route: &routev3.RouteAction{
						ClusterSpecifier: &routev3.RouteAction_Cluster{Cluster: cluster},
						Timeout:          durationpb.New(timeout),
						RetryPolicy:      rp,
					},
				},
			}},
		}},
	}
}

func adsBootstrap(t *testing.T, adsAddr string, staticClusters []config.Cluster) (*config.Bootstrap, string, string) {
	t.Helper()
	ingressAddr := freeTCPAddr(t)
	adminAddr := freeTCPAddr(t)

	staticYAML := ""
	for _, c := range staticClusters {
		ep := c.LoadAssignment.Endpoints[0].LBEndpoints[0].Endpoint.Address.SocketAddress
		staticYAML += fmt.Sprintf(`
    - name: %s
      type: STATIC
      load_assignment:
        cluster_name: %s
        endpoints:
          - lb_endpoints:
              - endpoint:
                  address:
                    socket_address:
                      address: %s
                      port_value: %d
`, c.Name, c.Name, ep.Address, ep.PortValue)
	}
	clustersSection := ""
	if staticYAML != "" {
		clustersSection = "  clusters:" + staticYAML
	}

	raw := fmt.Sprintf(`
node:
  id: govoy-m1-test
  cluster: m1-cluster
admin:
  address: %s
istio:
  ads:
    address: %s
    insecure: true
    initial_fetch_timeout: 5s
    backoff_base: 20ms
    backoff_max: 80ms
    required_types: [CDS, RDS]
static_resources:
%s
  listeners:
    - name: http_ingress
      address: %s
      filter_chains:
        - name: default
          filters:
            - name: envoy.filters.network.http_connection_manager
              typed_config:
                stat_prefix: ingress_http
                rds:
                  route_config_name: ai_routes
                  ads: true
                http_filters:
                  - name: envoy.filters.http.router
`, adminAddr, adsAddr, clustersSection, ingressAddr)

	cfg, err := config.Parse([]byte(raw))
	if err != nil {
		t.Fatalf("config.Parse: %v\n%s", err, raw)
	}
	return cfg, ingressAddr, adminAddr
}

func httpGet(t *testing.T, url string) (int, string) {
	t.Helper()
	client := &nethttp.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

// TestM1EndToEndWithGoControlPlane verifies hot updates of paths, clusters,
// timeouts, retries, /ready gating, and admin /xds against a real
// go-control-plane SotW ADS server without restarting govoy.
func TestM1EndToEndWithGoControlPlane(t *testing.T) {
	backend1 := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		_, _ = w.Write([]byte("from-backend-1:" + r.URL.Path))
	}))
	defer backend1.Close()

	var b2Attempts atomic.Int32
	backend2 := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		if r.URL.Path == "/v2/slow" {
			time.Sleep(150 * time.Millisecond)
		}
		if b2Attempts.Add(1) == 1 && r.URL.Path == "/v2/retry" {
			w.WriteHeader(nethttp.StatusInternalServerError)
			_, _ = w.Write([]byte("transient"))
			return
		}
		_, _ = w.Write([]byte("from-backend-2:" + r.URL.Path))
	}))
	defer backend2.Close()

	h1, p1 := hostPort(t, backend1.URL)
	h2, p2 := hostPort(t, backend2.URL)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen ads: %v", err)
	}
	adsAddr := lis.Addr().String()
	snapCache := gcpcache.NewSnapshotCache(true, gcpcache.IDHash{}, gcplog.NewDefaultLogger())
	grpcSrv := grpc.NewServer()
	discoveryv3.RegisterAggregatedDiscoveryServiceServer(grpcSrv, serverv3.NewServer(ctx, snapCache, nil))
	go func() { _ = grpcSrv.Serve(lis) }()
	defer grpcSrv.Stop()

	cfg, ingressAddr, adminAddr := adsBootstrap(t, adsAddr, nil)
	srv, err := server.New(cfg)
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("server.Start: %v", err)
	}
	defer func() {
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer shutCancel()
		_ = srv.Shutdown(shutCtx)
	}()

	// Before initial ADS sync: /ready must be 503, and data plane returns 503 warming (not 404).
	if code, _ := httpGet(t, "http://"+adminAddr+"/ready"); code != 503 {
		t.Fatalf("initial /ready = %d, want 503", code)
	}
	if code, body := httpGet(t, "http://"+ingressAddr+"/v1/hello"); code != 503 || !strings.Contains(body, "warming") {
		t.Fatalf("initial data plane = %d %q, want 503 warming", code, body)
	}

	// Push v1: /v1 -> backend1.
	snap1, err := gcpcache.NewSnapshot("v1", map[resourcev3.Type][]gcptypes.Resource{
		resourcev3.ClusterType: {cdsCluster("c1", h1, p1)},
		resourcev3.RouteType:   {rdsRouteConfig("ai_routes", "/v1", "c1", time.Second, "connect-failure", 0)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := snapCache.SetSnapshot(ctx, cfg.Node.ID, snap1); err != nil {
		t.Fatal(err)
	}

	waitUntil(t, 5*time.Second, "govoy /ready=200", func() bool {
		code, _ := httpGet(t, "http://"+adminAddr+"/ready")
		return code == 200
	})
	if code, body := httpGet(t, "http://"+ingressAddr+"/v1/hello"); code != 200 || body != "from-backend-1:/v1/hello" {
		t.Fatalf("v1 response = %d %q", code, body)
	}

	// Verify /xds exposes active generation and ACK versions.
	code, xdsBody := httpGet(t, "http://"+adminAddr+"/xds")
	if code != 200 {
		t.Fatalf("/xds status = %d", code)
	}
	var xdsJSON map[string]any
	if err := json.Unmarshal([]byte(xdsBody), &xdsJSON); err != nil {
		t.Fatalf("decode /xds: %v", err)
	}
	if ready, _ := xdsJSON["ready"].(bool); !ready {
		t.Fatalf("/xds ready = false: %s", xdsBody)
	}

	// Push v2 without restarting: new path /v2, new cluster c2, retry_on=5xx, num_retries=1.
	snap2, err := gcpcache.NewSnapshot("v2", map[resourcev3.Type][]gcptypes.Resource{
		resourcev3.ClusterType: {cdsCluster("c2", h2, p2)},
		resourcev3.RouteType:   {rdsRouteConfig("ai_routes", "/v2", "c2", time.Second, "5xx", 1)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := snapCache.SetSnapshot(ctx, cfg.Node.ID, snap2); err != nil {
		t.Fatal(err)
	}

	waitUntil(t, 5*time.Second, "v2 route active", func() bool {
		c, _ := httpGet(t, "http://"+ingressAddr+"/v2/retry")
		return c == 200
	})
	if b2Attempts.Load() != 2 {
		t.Fatalf("expected 2 attempts via updated retry policy, got %d", b2Attempts.Load())
	}
	if c, _ := httpGet(t, "http://"+ingressAddr+"/v1/hello"); c != 404 {
		t.Fatalf("old /v1 path after v2 update = %d, want 404", c)
	}

	// Push v3 without restarting: tighten route timeout to 30ms -> slow backend times out with 504.
	snap3, err := gcpcache.NewSnapshot("v3", map[resourcev3.Type][]gcptypes.Resource{
		resourcev3.ClusterType: {cdsCluster("c2", h2, p2)},
		resourcev3.RouteType:   {rdsRouteConfig("ai_routes", "/v2", "c2", 30*time.Millisecond, "", 0)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := snapCache.SetSnapshot(ctx, cfg.Node.ID, snap3); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 5*time.Second, "v3 tight timeout", func() bool {
		c, _ := httpGet(t, "http://"+ingressAddr+"/v2/slow")
		return c == 504
	})
}

// TestM1WarmingNACKReconnectStaticAndLoadUnderUpdate verifies the remaining M1
// acceptance criteria using fake.Server for deterministic push ordering and
// fault injection:
//   - RDS referencing an unready cluster warms without breaking the old route;
//   - invalid Any, duplicate resource names, and illegal references NACK while
//     keeping active config intact;
//   - ADS disconnect & reconnect does not clear active configuration;
//   - static clusters are preserved across dynamic CDS full-set updates;
//   - concurrent load experiences zero errors while clusters/routes hot-update.
func TestM1WarmingNACKReconnectStaticAndLoadUnderUpdate(t *testing.T) {
	s1 := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		time.Sleep(15 * time.Millisecond)
		_, _ = w.Write([]byte("S1"))
	}))
	defer s1.Close()

	s2 := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		time.Sleep(15 * time.Millisecond)
		_, _ = w.Write([]byte("S2"))
	}))
	defer s2.Close()

	staticSrv := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		_, _ = w.Write([]byte("STATIC"))
	}))
	defer staticSrv.Close()

	h1, p1 := hostPort(t, s1.URL)
	h2, p2 := hostPort(t, s2.URL)
	hs, ps := hostPort(t, staticSrv.URL)

	fakeADS := fake.New(t)
	staticCfg := config.Cluster{
		Name: "static_obs",
		LoadAssignment: config.LoadAssignment{
			ClusterName: "static_obs",
			Endpoints: []config.LocalityEndpoints{{
				LBEndpoints: []config.LBEndpoint{{
					Endpoint: config.Endpoint{
						Address: config.Address{SocketAddress: config.SocketAddress{Address: hs, PortValue: ps}},
					},
				}},
			}},
		},
	}

	cfg, ingressAddr, adminAddr := adsBootstrap(t, "127.0.0.1:1", []config.Cluster{staticCfg})
	srv, err := server.New(cfg, server.WithADSDialOptions(grpc.WithContextDialer(fakeADS.Dialer())))
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	srv.Clusters().SetRetireTiming(40*time.Millisecond, 2*time.Second)
	if err := srv.Start(); err != nil {
		t.Fatalf("server.Start: %v", err)
	}
	defer func() {
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer shutCancel()
		_ = srv.Shutdown(shutCtx)
	}()

	fakeADS.WaitRequestCount(t, 2)

	// 1. Push CDS v1 + RDS v1 -> Ready=true, /app -> S1, static_obs preserved.
	fakeADS.Push(xds.ClusterType, "v1", cdsCluster("c1", h1, p1))
	fakeADS.WaitACK(t, xds.ClusterType, "v1")
	fakeADS.Push(xds.RouteType, "v1", rdsRouteConfig("ai_routes", "/app", "c1", time.Second, "", 0))
	fakeADS.WaitACK(t, xds.RouteType, "v1")

	if code, _ := httpGet(t, "http://"+adminAddr+"/ready"); code != 200 {
		t.Fatalf("/ready = %d, want 200", code)
	}
	if code, body := httpGet(t, "http://"+ingressAddr+"/app"); code != 200 || body != "S1" {
		t.Fatalf("v1 response = %d %q, want 200 S1", code, body)
	}
	if srv.Clusters().Get("static_obs") == nil {
		t.Fatal("static_obs cluster was deleted by dynamic CDS v1")
	}

	// 2. Push RDS v2 pointing to unready cluster c2 -> /ready becomes 503 warming,
	//    while old route v1 still serves S1!
	fakeADS.Push(xds.RouteType, "v2", rdsRouteConfig("ai_routes", "/app", "c2", time.Second, "", 0))
	fakeADS.WaitACK(t, xds.RouteType, "v2")
	if code, _ := httpGet(t, "http://"+adminAddr+"/ready"); code != 503 {
		t.Fatalf("/ready during warming = %d, want 503", code)
	}
	if code, body := httpGet(t, "http://"+ingressAddr+"/app"); code != 200 || body != "S1" {
		t.Fatalf("response during warming = %d %q, want old route S1", code, body)
	}

	// Complete CDS v2 with c2 -> /ready returns 200 and /app switches to S2.
	fakeADS.Push(xds.ClusterType, "v2", cdsCluster("c1", h1, p1), cdsCluster("c2", h2, p2))
	fakeADS.WaitACK(t, xds.ClusterType, "v2")
	waitUntil(t, 2*time.Second, "/ready=200 after c2 arrives", func() bool {
		code, _ := httpGet(t, "http://"+adminAddr+"/ready")
		return code == 200
	})
	if code, body := httpGet(t, "http://"+ingressAddr+"/app"); code != 200 || body != "S2" {
		t.Fatalf("v2 response = %d %q, want 200 S2", code, body)
	}

	// 3. NACK checks (bad Any, duplicate name, illegal reference) keep active config intact.
	fakeADS.PushRaw(xds.ClusterType, "bad-any", &anypb.Any{TypeUrl: string(xds.RouteType), Value: []byte("junk")})
	waitUntil(t, 2*time.Second, "bad-any NACK", func() bool {
		for _, ack := range fakeADS.Acks() {
			if ack.NACK && ack.Type == string(xds.ClusterType) && ack.Version == "v2" {
				return true
			}
		}
		return false
	})

	fakeADS.Push(xds.ClusterType, "dup", cdsCluster("c2", h2, p2), cdsCluster("c2", h2, p2))
	waitUntil(t, 2*time.Second, "duplicate name NACK", func() bool {
		n := 0
		for _, ack := range fakeADS.Acks() {
			if ack.NACK && ack.Type == string(xds.ClusterType) && ack.Version == "v2" {
				n++
			}
		}
		return n >= 2
	})

	fakeADS.Push(xds.RouteType, "illegal-ref", rdsRouteConfig("ai_routes", "/app", "", time.Second, "", 0))
	waitUntil(t, 2*time.Second, "illegal empty cluster NACK", func() bool {
		for _, ack := range fakeADS.Acks() {
			if ack.NACK && ack.Type == string(xds.RouteType) && ack.Version == "v2" {
				return true
			}
		}
		return false
	})

	if code, body := httpGet(t, "http://"+ingressAddr+"/app"); code != 200 || body != "S2" {
		t.Fatalf("active config damaged after NACKs: %d %q", code, body)
	}

	// 4. Disconnect & reconnect ADS stream: active traffic stays intact and
	//    client resubscribes with last ACKed version v2 and empty nonce.
	reqsBefore := len(fakeADS.Requests())
	fakeADS.KillStream()
	if code, body := httpGet(t, "http://"+ingressAddr+"/app"); code != 200 || body != "S2" {
		t.Fatalf("active config lost during ADS disconnect: %d %q", code, body)
	}
	waitUntil(t, 2*time.Second, "ADS reconnect resubscription", func() bool {
		reqs := fakeADS.Requests()[reqsBefore:]
		var seenCDS, seenRDS bool
		for _, r := range reqs {
			if r.Type == string(xds.ClusterType) && r.Version == "v2" && r.Nonce == "" {
				seenCDS = true
			}
			if r.Type == string(xds.RouteType) && r.Version == "v2" && r.Nonce == "" {
				seenRDS = true
			}
		}
		return seenCDS && seenRDS
	})

	// 5. Continuous concurrent load while swapping clusters & routes repeatedly:
	//    zero errors allowed (no premature old-cluster close).
	loadCtx, stopLoad := context.WithCancel(context.Background())
	var totalReqs, failedReqs atomic.Int64
	var loadWG sync.WaitGroup
	for w := 0; w < 6; w++ {
		loadWG.Add(1)
		go func() {
			defer loadWG.Done()
			client := &nethttp.Client{Timeout: 2 * time.Second}
			for loadCtx.Err() == nil {
				totalReqs.Add(1)
				resp, err := client.Get("http://" + ingressAddr + "/app")
				if err != nil {
					failedReqs.Add(1)
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != 200 {
					failedReqs.Add(1)
				}
			}
		}()
	}

	// Flip endpoints in-place (c1 -> S1 vs S2) and switch clusters via
	// make-before-break (add target cluster -> switch RDS -> retire old
	// cluster) under live traffic.
	for round := 3; round <= 6; round++ {
		ver := fmt.Sprintf("v%d", round)
		if round%2 == 1 {
			// Make-before-break: ensure c1 exists alongside c2, switch RDS to c1, then drop c2.
			fakeADS.Push(xds.ClusterType, ver+"a", cdsCluster("c1", h1, p1), cdsCluster("c2", h2, p2))
			fakeADS.WaitACK(t, xds.ClusterType, ver+"a")
			fakeADS.Push(xds.RouteType, ver, rdsRouteConfig("ai_routes", "/app", "c1", time.Second, "", 0))
			fakeADS.WaitACK(t, xds.RouteType, ver)
			fakeADS.Push(xds.ClusterType, ver+"b", cdsCluster("c1", h1, p1))
			fakeADS.WaitACK(t, xds.ClusterType, ver+"b")
		} else {
			// In-place endpoint swap on c1 (h1 -> h2), then make-before-break to c2.
			fakeADS.Push(xds.ClusterType, ver+"a", cdsCluster("c1", h2, p2))
			fakeADS.WaitACK(t, xds.ClusterType, ver+"a")
			time.Sleep(15 * time.Millisecond)
			fakeADS.Push(xds.ClusterType, ver+"b", cdsCluster("c1", h2, p2), cdsCluster("c2", h2, p2))
			fakeADS.WaitACK(t, xds.ClusterType, ver+"b")
			fakeADS.Push(xds.RouteType, ver, rdsRouteConfig("ai_routes", "/app", "c2", time.Second, "", 0))
			fakeADS.WaitACK(t, xds.RouteType, ver)
			fakeADS.Push(xds.ClusterType, ver+"c", cdsCluster("c2", h2, p2))
			fakeADS.WaitACK(t, xds.ClusterType, ver+"c")
		}
		time.Sleep(30 * time.Millisecond)
	}

	stopLoad()
	loadWG.Wait()

	if totalReqs.Load() == 0 {
		t.Fatal("load test executed zero requests")
	}
	if failedReqs.Load() > 0 {
		t.Fatalf("continuous load saw %d/%d failed requests during config updates", failedReqs.Load(), totalReqs.Load())
	}
}
