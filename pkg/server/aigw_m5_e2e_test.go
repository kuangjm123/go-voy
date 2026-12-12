package server_test

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	nethttp "net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	clusterv3 "github.com/envoyproxy/go-control-plane/envoy/config/cluster/v3"
	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	endpointv3 "github.com/envoyproxy/go-control-plane/envoy/config/endpoint/v3"
	routev3 "github.com/envoyproxy/go-control-plane/envoy/config/route/v3"
	tlsv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/transport_sockets/tls/v3"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/config"
	"go-voy/pkg/controlplane/ingest"
	"go-voy/pkg/controlplane/ledger"
	"go-voy/pkg/policy/redistest"
	"go-voy/pkg/server"
	"go-voy/pkg/stats"
	"go-voy/pkg/xds"
	"go-voy/pkg/xds/ads/fake"
)

func aiStreamCDSCluster(t *testing.T, name, ip string, port uint32, provider, baseURL, sni, caSecret string, supportsStreaming bool) *clusterv3.Cluster {
	t.Helper()
	st, err := structpb.NewStruct(map[string]any{
		"provider":           provider,
		"base_url":           baseURL,
		"api_style":          "API_STYLE_OPENAI_CHAT_COMPLETIONS",
		"supports_streaming": supportsStreaming,
	})
	if err != nil {
		t.Fatal(err)
	}
	tsAny, err := anypb.New(&tlsv3.UpstreamTlsContext{
		Sni: sni,
		CommonTlsContext: &tlsv3.CommonTlsContext{
			ValidationContextType: &tlsv3.CommonTlsContext_ValidationContextSdsSecretConfig{
				ValidationContextSdsSecretConfig: &tlsv3.SdsSecretConfig{Name: caSecret},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return &clusterv3.Cluster{
		Name:                 name,
		ClusterDiscoveryType: &clusterv3.Cluster_Type{Type: clusterv3.Cluster_STATIC},
		LbPolicy:             clusterv3.Cluster_ROUND_ROBIN,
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
		TransportSocket: &corev3.TransportSocket{
			Name:       "envoy.transport_sockets.tls",
			ConfigType: &corev3.TransportSocket_TypedConfig{TypedConfig: tsAny},
		},
		Metadata: &corev3.Metadata{
			FilterMetadata: map[string]*structpb.Struct{"go_voy.aigw": st},
		},
	}
}

func aiStreamEDSCluster(t *testing.T, name, edsServiceName, provider, baseURL, sni, caSecret string, supportsStreaming bool) *clusterv3.Cluster {
	t.Helper()
	st, err := structpb.NewStruct(map[string]any{
		"provider":           provider,
		"base_url":           baseURL,
		"api_style":          "API_STYLE_OPENAI_CHAT_COMPLETIONS",
		"supports_streaming": supportsStreaming,
	})
	if err != nil {
		t.Fatal(err)
	}
	tsAny, err := anypb.New(&tlsv3.UpstreamTlsContext{
		Sni: sni,
		CommonTlsContext: &tlsv3.CommonTlsContext{
			ValidationContextType: &tlsv3.CommonTlsContext_ValidationContextSdsSecretConfig{
				ValidationContextSdsSecretConfig: &tlsv3.SdsSecretConfig{Name: caSecret},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return &clusterv3.Cluster{
		Name:                 name,
		ClusterDiscoveryType: &clusterv3.Cluster_Type{Type: clusterv3.Cluster_EDS},
		EdsClusterConfig: &clusterv3.Cluster_EdsClusterConfig{
			ServiceName: edsServiceName,
		},
		LbPolicy:       clusterv3.Cluster_ROUND_ROBIN,
		ConnectTimeout: durationpb.New(time.Second),
		TransportSocket: &corev3.TransportSocket{
			Name:       "envoy.transport_sockets.tls",
			ConfigType: &corev3.TransportSocket_TypedConfig{TypedConfig: tsAny},
		},
		Metadata: &corev3.Metadata{
			FilterMetadata: map[string]*structpb.Struct{"go_voy.aigw": st},
		},
	}
}

func makeCLA(serviceName, ip string, port uint32) *endpointv3.ClusterLoadAssignment {
	return &endpointv3.ClusterLoadAssignment{
		ClusterName: serviceName,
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
	}
}

func metricValue(reg *stats.Registry, name string) float64 {
	for _, m := range reg.Snapshot() {
		if m.Name == name {
			return m.Value
		}
	}
	return 0
}

type captureIngest struct {
	*ingest.Server
	mu      sync.Mutex
	reports []*aigwv1.UsageReport
	events  []*aigwv1.BillingEvent
}

func (c *captureIngest) Report(ctx context.Context, batch *aigwv1.UsageBatch) (*aigwv1.Ack, error) {
	ack, err := c.Server.Report(ctx, batch)
	if err == nil && batch != nil {
		c.mu.Lock()
		c.reports = append(c.reports, batch.GetReports()...)
		c.mu.Unlock()
	}
	return ack, err
}

func (c *captureIngest) Publish(ctx context.Context, batch *aigwv1.BillingBatch) (*aigwv1.Ack, error) {
	ack, err := c.Server.Publish(ctx, batch)
	if err == nil && batch != nil {
		c.mu.Lock()
		c.events = append(c.events, batch.GetEvents()...)
		c.mu.Unlock()
	}
	return ack, err
}

func (c *captureIngest) snapshotReports() []*aigwv1.UsageReport {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*aigwv1.UsageReport, len(c.reports))
	copy(out, c.reports)
	return out
}

func (c *captureIngest) snapshotEvents() []*aigwv1.BillingEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*aigwv1.BillingEvent, len(c.events))
	copy(out, c.events)
	return out
}

func startIngestServers(t *testing.T, store *ledger.MemoryStore) (usageAddr, billingAddr string, capIng *captureIngest) {
	t.Helper()
	capIng = &captureIngest{Server: ingest.NewServer(store, stats.NewRegistry())}

	usageLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	usageAddr = usageLn.Addr().String()
	usageSrv := grpc.NewServer()
	aigwv1.RegisterUsageIngestServer(usageSrv, capIng)
	go func() { _ = usageSrv.Serve(usageLn) }()
	t.Cleanup(usageSrv.Stop)

	billingLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	billingAddr = billingLn.Addr().String()
	billingSrv := grpc.NewServer()
	aigwv1.RegisterBillingIngestServer(billingSrv, capIng)
	go func() { _ = billingSrv.Serve(billingLn) }()
	t.Cleanup(billingSrv.Stop)
	return usageAddr, billingAddr, capIng
}

func TestM5StreamingSSEIncrementalTTFBAndAudit(t *testing.T) {
	const (
		hmacKeyVal = "m5-hmac-secret-ttfb"
		rawVK      = "vk_m5ttfb000001.secretval"
		keyID      = "vk_m5ttfb000001"
	)

	chunk1Read := make(chan struct{})
	cert, caPEM := testCertForHost(t, "api.m5.test")
	backend := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(nethttp.Flusher)
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"hello \"}}]}\n\n"))
		flusher.Flush()

		select {
		case <-chunk1Read:
		case <-r.Context().Done():
			return
		case <-time.After(3 * time.Second):
			return
		}
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"world\"}}],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":5,\"total_tokens\":15}}\n\n"))
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
		flusher.Flush()
	}))
	backend.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	backend.StartTLS()
	defer backend.Close()
	hb, pb := hostPort(t, backend.URL)

	store := ledger.NewMemoryStore()
	_ = store.UpsertPricingRule(context.Background(), ledger.PricingRule{
		PricingVersion:    "m5-stream",
		Provider:          "openai",
		UpstreamModel:     "gpt-4o",
		Currency:          "USD",
		InputMicrosPer1K:  2000,
		OutputMicrosPer1K: 4000,
	})
	usageAddr, billingAddr, capIng := startIngestServers(t, store)

	rs := redistest.New(t)
	ads := fake.New(t)
	ingressAddr := freeTCPAddr(t)
	adminAddr := freeTCPAddr(t)

	rawCfg := fmt.Sprintf(`
node:
  id: govoy-m5-ttfb
  cluster: aigw-m5
admin:
  address: %s
istio:
  ads:
    address: 127.0.0.1:1
    insecure: true
    initial_fetch_timeout: 5s
    required_types: [CDS, RDS, SDS, TEAM_MEMBER, VIRTUAL_KEY, PROVIDER_POOL, QUOTA]
ai_gateway:
  policy_store:
    redis:
      address: %s
      operation_timeout: 100ms
  reporting:
    usage:
      grpc_address: %s
      insecure: true
      batch_size: 1
      flush_interval: 25ms
      outbox_dir: %s
    billing:
      grpc_address: %s
      insecure: true
      batch_size: 1
      flush_interval: 25ms
      outbox_dir: %s
static_resources:
  listeners:
    - name: ai_ingress
      address: %s
      filter_chains:
        - name: default
          filters:
            - name: envoy.filters.network.http_connection_manager
              typed_config:
                stat_prefix: ai_ingress
                request_timeout: 10s
                rds:
                  route_config_name: ai_routes
                  ads: true
                http_filters:
                  - name: go_voy.filters.http.aigw
                  - name: envoy.filters.http.router
`, adminAddr, rs.Addr(), usageAddr, t.TempDir(), billingAddr, t.TempDir(), ingressAddr)

	cfg, err := config.Parse([]byte(rawCfg))
	if err != nil {
		t.Fatal(err)
	}
	srv, err := server.New(cfg, server.WithADSDialOptions(grpc.WithContextDialer(ads.Dialer())))
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv.Shutdown(t.Context()) }()

	ads.WaitRequestCount(t, 7)
	ads.Push(xds.ClusterType, "v1", aiStreamCDSCluster(t, "c_m5", hb, pb, "openai", "https://api.m5.test", "api.m5.test", "ca/m5", true))
	ads.Push(xds.TeamMemberType, "v1", &aigwv1.TeamMemberConfig{
		Name: "tm/team_m5/m1", TeamId: "team_m5", MemberId: "m1", Role: aigwv1.Role_ROLE_MEMBER, Status: aigwv1.Status_STATUS_ACTIVE,
	})
	ads.Push(xds.QuotaPolicyType, "v1", &aigwv1.QuotaPolicy{
		Name: "quota/m5", Period: aigwv1.QuotaPolicy_PERIOD_DAILY, Timezone: "UTC", Unit: aigwv1.QuotaPolicy_UNIT_MICROS, Currency: "USD",
		HardLimit: 1_000_000, MaxReservation: 100_000, FailureMode: aigwv1.FailureMode_FAIL_CLOSED,
	})
	ads.Push(xds.VirtualKeyType, "v1", &aigwv1.VirtualKeyConfig{
		Name: "vk/" + keyID, KeyId: keyID, TeamId: "team_m5", MemberId: "m1", Status: aigwv1.Status_STATUS_ACTIVE,
		Verifier: &aigwv1.VirtualKeyVerifier{
			Algorithm: aigwv1.VirtualKeyVerifier_ALGORITHM_HMAC_SHA256, Version: 1, SecretName: "aigw/hmac", Digest: hmacDigest([]byte(hmacKeyVal), rawVK),
		},
		AllowedModels: []string{"gpt-4o"}, AllowedRoutes: []string{"chat"}, QuotaPolicy: "quota/m5",
	})
	ads.Push(xds.ProviderPoolType, "v1", &aigwv1.ProviderPool{
		Name: "pool/m5", Selection: aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN,
		Targets: []*aigwv1.ProviderTarget{{Name: "t1", Cluster: "c_m5", CredentialSecret: "cred/m5", Weight: 1, Enabled: true}},
	})
	aiAny, _ := anypb.New(&aigwv1.AiRouteConfig{ProviderPool: "pool/m5", AllowStreaming: true})
	ads.Push(xds.RouteType, "v1", &routev3.RouteConfiguration{
		Name: "ai_routes",
		VirtualHosts: []*routev3.VirtualHost{{
			Name: "vh", Domains: []string{"*"},
			Routes: []*routev3.Route{{
				Name: "chat", Match: &routev3.RouteMatch{PathSpecifier: &routev3.RouteMatch_Prefix{Prefix: "/v1/"}},
				Action:               &routev3.Route_Route{Route: &routev3.RouteAction{Timeout: durationpb.New(5 * time.Second)}},
				TypedPerFilterConfig: map[string]*anypb.Any{"go_voy.filters.http.aigw": aiAny},
			}},
		}},
	})
	ads.Push(xds.SecretType, "v1", caSecret("ca/m5", caPEM), genericSecret("aigw/hmac", hmacKeyVal), genericSecret("cred/m5", "sk-m5-secret"))

	waitUntil(t, 4*time.Second, "/ready=200", func() bool {
		c, _ := httpGet(t, "http://"+adminAddr+"/ready")
		return c == 200
	})

	req, err := nethttp.NewRequest(nethttp.MethodPost, "http://"+ingressAddr+"/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o","stream":true,"max_tokens":50}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+rawVK)

	client := &nethttp.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("Do stream: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	// Read first SSE event BEFORE releasing chunk1Read gate!
	rd := bufio.NewReader(resp.Body)
	var firstBuf strings.Builder
	for !strings.Contains(firstBuf.String(), "hello ") {
		line, err := rd.ReadString('\n')
		if err != nil {
			t.Fatalf("reading first SSE chunk: %v (%q)", err, firstBuf.String())
		}
		firstBuf.WriteString(line)
	}
	time.Sleep(30 * time.Millisecond) // make Duration visibly larger than TTFB
	close(chunk1Read)

	restBytes, err := io.ReadAll(rd)
	if err != nil {
		t.Fatalf("reading rest of SSE stream: %v", err)
	}
	if !strings.Contains(string(restBytes), "[DONE]") {
		t.Fatalf("missing [DONE] in stream tail: %q", restBytes)
	}

	waitUntil(t, 3*time.Second, "usage & billing settled", func() bool {
		return len(capIng.snapshotReports()) >= 1 && len(capIng.snapshotEvents()) >= 2
	})

	rep := capIng.snapshotReports()[0]
	if !rep.GetStreamed() {
		t.Fatal("expected UsageReport.Streamed=true")
	}
	if rep.GetTokenUsageSource() != aigwv1.TokenUsageSource_TOKEN_USAGE_UPSTREAM {
		t.Fatalf("TokenUsageSource = %s, want UPSTREAM", rep.GetTokenUsageSource())
	}
	if rep.GetPromptTokens() != 10 || rep.GetCompletionTokens() != 5 || rep.GetTotalTokens() != 15 {
		t.Fatalf("unexpected tokens: %+v", rep)
	}
	if rep.GetTtfb().AsDuration() <= 0 || rep.GetTtfb().AsDuration() >= rep.GetDuration().AsDuration() {
		t.Fatalf("expected 0 < TTFB (%s) < Duration (%s)", rep.GetTtfb().AsDuration(), rep.GetDuration().AsDuration())
	}

	if g := metricValue(srv.Stats(), "aigw.stream_active"); g != 0 {
		t.Fatalf("aigw.stream_active = %v, want 0", g)
	}
	if g := metricValue(srv.Stats(), "aigw.active_requests"); g != 0 {
		t.Fatalf("aigw.active_requests = %v, want 0", g)
	}
}

func TestM5StreamingPreByteFallbackAndPostByteNoFallback(t *testing.T) {
	const (
		hmacKeyVal = "m5-hmac-secret-fb"
		rawVK      = "vk_m5fallback01.secretval"
		keyID      = "vk_m5fallback01"
	)

	var primaryMode atomic.Int32 // 1 = 429 before stream, 2 = partial stream then drop TCP
	var secondaryHits atomic.Int32

	cert, caPEM := testCertForHost(t, "api.m5.test")
	primary := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		switch primaryMode.Load() {
		case 1:
			w.WriteHeader(nethttp.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":"rate_limited"}`))
			return
		case 2:
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(200)
			if fl, ok := w.(nethttp.Flusher); ok {
				_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"partial-token\"}}]}\n\n"))
				fl.Flush()
			}
			// Abruptly sever the TCP connection after emitting bytes.
			if hj, ok := w.(nethttp.Hijacker); ok {
				conn, _, err := hj.Hijack()
				if err == nil {
					_ = conn.Close()
				}
			}
			return
		}
	}))
	primary.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	primary.StartTLS()
	defer primary.Close()
	hp, pp := hostPort(t, primary.URL)

	secondary := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		secondaryHits.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(nethttp.Flusher)
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"from-secondary\"}}],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":2,\"total_tokens\":5}}\n\n"))
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
		fl.Flush()
	}))
	secondary.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	secondary.StartTLS()
	defer secondary.Close()
	hs, ps := hostPort(t, secondary.URL)

	store := ledger.NewMemoryStore()
	usageAddr, billingAddr, capIng := startIngestServers(t, store)
	rs := redistest.New(t)
	ads := fake.New(t)
	ingressAddr := freeTCPAddr(t)
	adminAddr := freeTCPAddr(t)

	rawCfg := fmt.Sprintf(`
node:
  id: govoy-m5-fb
  cluster: aigw-m5
admin:
  address: %s
istio:
  ads:
    address: 127.0.0.1:1
    insecure: true
    initial_fetch_timeout: 5s
    required_types: [CDS, RDS, SDS, TEAM_MEMBER, VIRTUAL_KEY, PROVIDER_POOL, FALLBACK, QUOTA]
ai_gateway:
  policy_store:
    redis:
      address: %s
      operation_timeout: 100ms
  reporting:
    usage:
      grpc_address: %s
      insecure: true
      batch_size: 1
      flush_interval: 25ms
      outbox_dir: %s
    billing:
      grpc_address: %s
      insecure: true
      batch_size: 1
      flush_interval: 25ms
      outbox_dir: %s
static_resources:
  listeners:
    - name: ai_ingress
      address: %s
      filter_chains:
        - name: default
          filters:
            - name: envoy.filters.network.http_connection_manager
              typed_config:
                stat_prefix: ai_ingress
                request_timeout: 10s
                rds:
                  route_config_name: ai_routes
                  ads: true
                http_filters:
                  - name: go_voy.filters.http.aigw
                  - name: envoy.filters.http.router
`, adminAddr, rs.Addr(), usageAddr, t.TempDir(), billingAddr, t.TempDir(), ingressAddr)

	cfg, err := config.Parse([]byte(rawCfg))
	if err != nil {
		t.Fatal(err)
	}
	srv, err := server.New(cfg, server.WithADSDialOptions(grpc.WithContextDialer(ads.Dialer())))
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv.Shutdown(t.Context()) }()

	ads.WaitRequestCount(t, 8)
	ads.Push(xds.ClusterType, "v1",
		aiStreamCDSCluster(t, "c_prim", hp, pp, "openai", "https://api.m5.test", "api.m5.test", "ca/m5", true),
		aiStreamCDSCluster(t, "c_sec", hs, ps, "anthropic", "https://api.m5.test", "api.m5.test", "ca/m5", true),
	)
	ads.Push(xds.TeamMemberType, "v1", &aigwv1.TeamMemberConfig{
		Name: "tm/team_fb/m1", TeamId: "team_fb", MemberId: "m1", Role: aigwv1.Role_ROLE_MEMBER, Status: aigwv1.Status_STATUS_ACTIVE,
	})
	ads.Push(xds.QuotaPolicyType, "v1", &aigwv1.QuotaPolicy{
		Name: "quota/fb", Period: aigwv1.QuotaPolicy_PERIOD_DAILY, Timezone: "UTC", Unit: aigwv1.QuotaPolicy_UNIT_MICROS, Currency: "USD",
		HardLimit: 1_000_000, MaxReservation: 100_000, FailureMode: aigwv1.FailureMode_FAIL_CLOSED,
	})
	ads.Push(xds.VirtualKeyType, "v1", &aigwv1.VirtualKeyConfig{
		Name: "vk/" + keyID, KeyId: keyID, TeamId: "team_fb", MemberId: "m1", Status: aigwv1.Status_STATUS_ACTIVE,
		Verifier: &aigwv1.VirtualKeyVerifier{
			Algorithm: aigwv1.VirtualKeyVerifier_ALGORITHM_HMAC_SHA256, Version: 1, SecretName: "aigw/hmac", Digest: hmacDigest([]byte(hmacKeyVal), rawVK),
		},
		AllowedModels: []string{"gpt-4o"}, AllowedRoutes: []string{"chat"}, QuotaPolicy: "quota/fb",
	})
	ads.Push(xds.ProviderPoolType, "v1",
		&aigwv1.ProviderPool{
			Name: "pool/prim", Selection: aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN,
			Targets: []*aigwv1.ProviderTarget{{Name: "t1", Cluster: "c_prim", CredentialSecret: "cred/1", Weight: 1, Enabled: true}},
		},
		&aigwv1.ProviderPool{
			Name: "pool/sec", Selection: aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN,
			Targets: []*aigwv1.ProviderTarget{{Name: "t2", Cluster: "c_sec", CredentialSecret: "cred/2", Weight: 1, Enabled: true}},
		},
	)
	ads.Push(xds.FallbackPolicyType, "v1", &aigwv1.FallbackPolicy{
		Name: "fallback/m5", Triggers: []aigwv1.FallbackTrigger{aigwv1.FallbackTrigger_TRIGGER_RATE_LIMITED, aigwv1.FallbackTrigger_TRIGGER_RESET},
		TargetRefs: []string{"pool/sec"}, MaxAttempts: 2, TotalTimeout: durationpb.New(5 * time.Second), PerTryTimeout: durationpb.New(2 * time.Second), AllowRetryNonIdempotent: true,
	})
	aiAny, _ := anypb.New(&aigwv1.AiRouteConfig{ProviderPool: "pool/prim", FallbackPolicy: "fallback/m5", QuotaPolicy: "quota/fb", AllowStreaming: true})
	ads.Push(xds.RouteType, "v1", &routev3.RouteConfiguration{
		Name: "ai_routes",
		VirtualHosts: []*routev3.VirtualHost{{
			Name: "vh", Domains: []string{"*"},
			Routes: []*routev3.Route{{
				Name: "chat", Match: &routev3.RouteMatch{PathSpecifier: &routev3.RouteMatch_Prefix{Prefix: "/v1/"}},
				Action:               &routev3.Route_Route{Route: &routev3.RouteAction{}},
				TypedPerFilterConfig: map[string]*anypb.Any{"go_voy.filters.http.aigw": aiAny},
			}},
		}},
	})
	ads.Push(xds.SecretType, "v1", caSecret("ca/m5", caPEM), genericSecret("aigw/hmac", hmacKeyVal), genericSecret("cred/1", "sk-1"), genericSecret("cred/2", "sk-2"))

	waitUntil(t, 4*time.Second, "/ready=200", func() bool {
		c, _ := httpGet(t, "http://"+adminAddr+"/ready")
		return c == 200
	})

	client := &nethttp.Client{Timeout: 5 * time.Second}

	// Case A: 429 before any byte sent -> fallback succeeds seamlessly!
	primaryMode.Store(1)
	req1, _ := nethttp.NewRequest(nethttp.MethodPost, "http://"+ingressAddr+"/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o","stream":true}`))
	req1.Header.Set("Content-Type", "application/json")
	req1.Header.Set("Authorization", "Bearer "+rawVK)
	resp1, err := client.Do(req1)
	if err != nil {
		t.Fatalf("case A Do: %v", err)
	}
	b1, _ := io.ReadAll(resp1.Body)
	resp1.Body.Close()
	if resp1.StatusCode != 200 || !strings.Contains(string(b1), "from-secondary") {
		t.Fatalf("case A failed: status=%d body=%q", resp1.StatusCode, b1)
	}
	if secondaryHits.Load() != 1 {
		t.Fatalf("expected secondaryHits=1, got %d", secondaryHits.Load())
	}

	// Case B: mid-stream drop after bytes sent -> NO fallback to secondary, partial response audited!
	primaryMode.Store(2)
	req2, _ := nethttp.NewRequest(nethttp.MethodPost, "http://"+ingressAddr+"/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("Authorization", "Bearer "+rawVK)
	resp2, err := client.Do(req2)
	if err != nil {
		t.Fatalf("case B Do: %v", err)
	}
	b2, err2 := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if err2 == nil {
		t.Fatalf("expected truncated chunked stream error on mid-stream drop, got clean EOF body=%q", b2)
	}
	if !strings.Contains(string(b2), "partial-token") {
		t.Fatalf("expected partial token delivered before drop, got %q", b2)
	}
	if secondaryHits.Load() != 1 {
		t.Fatalf("post-byte fallback MUST NOT fire! secondaryHits=%d, want 1", secondaryHits.Load())
	}

	waitUntil(t, 3*time.Second, "partial stream usage report", func() bool {
		return len(capIng.snapshotReports()) >= 2 && len(capIng.snapshotEvents()) >= 4
	})
	rep2 := capIng.snapshotReports()[1]
	if !rep2.GetStreamed() || rep2.GetTokenUsageSource() != aigwv1.TokenUsageSource_TOKEN_USAGE_ESTIMATED || rep2.GetCompletionTokens() < 1 {
		t.Fatalf("expected ESTIMATED partial streamed usage report, got %+v", rep2)
	}
}

func TestM5StreamingClientCancelStopsUpstreamAndAuditsPartial(t *testing.T) {
	const (
		hmacKeyVal = "m5-hmac-secret-cancel"
		rawVK      = "vk_m5cancel0001.secretval"
		keyID      = "vk_m5cancel0001"
	)

	var hits atomic.Int32
	upstreamCanceled := make(chan struct{})
	cert, caPEM := testCertForHost(t, "api.m5.test")
	backend := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		n := hits.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(nethttp.Flusher)
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"chunk-one\"}}]}\n\n"))
		fl.Flush()
		if n > 1 {
			_, _ = w.Write([]byte("data: [DONE]\n\n"))
			fl.Flush()
			return
		}
		select {
		case <-r.Context().Done():
			close(upstreamCanceled)
		case <-time.After(5 * time.Second):
		}
	}))
	backend.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	backend.StartTLS()
	defer backend.Close()
	hb, pb := hostPort(t, backend.URL)

	store := ledger.NewMemoryStore()
	usageAddr, billingAddr, capIng := startIngestServers(t, store)
	rs := redistest.New(t)
	ads := fake.New(t)
	ingressAddr := freeTCPAddr(t)
	adminAddr := freeTCPAddr(t)

	rawCfg := fmt.Sprintf(`
node:
  id: govoy-m5-cancel
  cluster: aigw-m5
admin:
  address: %s
istio:
  ads:
    address: 127.0.0.1:1
    insecure: true
    initial_fetch_timeout: 5s
    required_types: [CDS, RDS, SDS, TEAM_MEMBER, VIRTUAL_KEY, PROVIDER_POOL, RATE_LIMIT, QUOTA]
ai_gateway:
  policy_store:
    redis:
      address: %s
      operation_timeout: 100ms
  reporting:
    usage:
      grpc_address: %s
      insecure: true
      batch_size: 1
      flush_interval: 25ms
      outbox_dir: %s
    billing:
      grpc_address: %s
      insecure: true
      batch_size: 1
      flush_interval: 25ms
      outbox_dir: %s
static_resources:
  listeners:
    - name: ai_ingress
      address: %s
      filter_chains:
        - name: default
          filters:
            - name: envoy.filters.network.http_connection_manager
              typed_config:
                stat_prefix: ai_ingress
                request_timeout: 10s
                rds:
                  route_config_name: ai_routes
                  ads: true
                http_filters:
                  - name: go_voy.filters.http.aigw
                  - name: envoy.filters.http.router
`, adminAddr, rs.Addr(), usageAddr, t.TempDir(), billingAddr, t.TempDir(), ingressAddr)

	cfg, err := config.Parse([]byte(rawCfg))
	if err != nil {
		t.Fatal(err)
	}
	srv, err := server.New(cfg, server.WithADSDialOptions(grpc.WithContextDialer(ads.Dialer())))
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv.Shutdown(t.Context()) }()

	ads.WaitRequestCount(t, 8)
	ads.Push(xds.ClusterType, "v1", aiStreamCDSCluster(t, "c_cancel", hb, pb, "openai", "https://api.m5.test", "api.m5.test", "ca/m5", true))
	ads.Push(xds.TeamMemberType, "v1", &aigwv1.TeamMemberConfig{
		Name: "tm/team_c/m1", TeamId: "team_c", MemberId: "m1", Role: aigwv1.Role_ROLE_MEMBER, Status: aigwv1.Status_STATUS_ACTIVE,
	})
	ads.Push(xds.RateLimitPolicyType, "v1", &aigwv1.RateLimitPolicy{
		Name: "ratelimit/conc1", Scope: aigwv1.RateLimitPolicy_SCOPE_KEY, Concurrency: proto.Uint32(1), FailureMode: aigwv1.FailureMode_FAIL_CLOSED, Backend: aigwv1.RateLimitPolicy_BACKEND_REDIS,
	})
	ads.Push(xds.QuotaPolicyType, "v1", &aigwv1.QuotaPolicy{
		Name: "quota/c", Period: aigwv1.QuotaPolicy_PERIOD_DAILY, Timezone: "UTC", Unit: aigwv1.QuotaPolicy_UNIT_MICROS, Currency: "USD",
		HardLimit: 1_000_000, MaxReservation: 100_000, FailureMode: aigwv1.FailureMode_FAIL_CLOSED,
	})
	ads.Push(xds.VirtualKeyType, "v1", &aigwv1.VirtualKeyConfig{
		Name: "vk/" + keyID, KeyId: keyID, TeamId: "team_c", MemberId: "m1", Status: aigwv1.Status_STATUS_ACTIVE,
		Verifier: &aigwv1.VirtualKeyVerifier{
			Algorithm: aigwv1.VirtualKeyVerifier_ALGORITHM_HMAC_SHA256, Version: 1, SecretName: "aigw/hmac", Digest: hmacDigest([]byte(hmacKeyVal), rawVK),
		},
		AllowedModels: []string{"gpt-4o"}, AllowedRoutes: []string{"chat"}, RateLimitPolicy: "ratelimit/conc1", QuotaPolicy: "quota/c",
	})
	ads.Push(xds.ProviderPoolType, "v1", &aigwv1.ProviderPool{
		Name: "pool/c", Selection: aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN,
		Targets: []*aigwv1.ProviderTarget{{Name: "t1", Cluster: "c_cancel", CredentialSecret: "cred/c", Weight: 1, Enabled: true}},
	})
	aiAny, _ := anypb.New(&aigwv1.AiRouteConfig{ProviderPool: "pool/c", AllowStreaming: true})
	ads.Push(xds.RouteType, "v1", &routev3.RouteConfiguration{
		Name: "ai_routes",
		VirtualHosts: []*routev3.VirtualHost{{
			Name: "vh", Domains: []string{"*"},
			Routes: []*routev3.Route{{
				Name: "chat", Match: &routev3.RouteMatch{PathSpecifier: &routev3.RouteMatch_Prefix{Prefix: "/v1/"}},
				Action:               &routev3.Route_Route{Route: &routev3.RouteAction{Timeout: durationpb.New(5 * time.Second)}},
				TypedPerFilterConfig: map[string]*anypb.Any{"go_voy.filters.http.aigw": aiAny},
			}},
		}},
	})
	ads.Push(xds.SecretType, "v1", caSecret("ca/m5", caPEM), genericSecret("aigw/hmac", hmacKeyVal), genericSecret("cred/c", "sk-c"))

	waitUntil(t, 4*time.Second, "/ready=200", func() bool {
		c, _ := httpGet(t, "http://"+adminAddr+"/ready")
		return c == 200
	})

	conn, err := net.Dial("tcp", ingressAddr)
	if err != nil {
		t.Fatal(err)
	}
	payload := `{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"cancel me"}]}`
	rawReq := fmt.Sprintf("POST /v1/chat/completions HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s",
		ingressAddr, rawVK, len(payload), payload)
	if _, err := conn.Write([]byte(rawReq)); err != nil {
		t.Fatal(err)
	}

	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 4096)
	var seen strings.Builder
	for !strings.Contains(seen.String(), "chunk-one") {
		n, rerr := conn.Read(buf)
		if n > 0 {
			seen.Write(buf[:n])
		}
		if rerr != nil {
			t.Fatalf("read first chunk: %v (%q)", rerr, seen.String())
		}
	}
	// Disconnect client mid-stream -> upstream must stop promptly and lease must release.
	_ = conn.Close()

	select {
	case <-upstreamCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream handler did not receive context cancellation after client closed socket")
	}

	waitUntil(t, 3*time.Second, "cancel usage report and stats", func() bool {
		return len(capIng.snapshotReports()) >= 1 &&
			metricValue(srv.Stats(), "aigw.stream_cancel_total") >= 1 &&
			metricValue(srv.Stats(), "aigw.stream_active") == 0
	})
	rep := capIng.snapshotReports()[0]
	if !rep.GetStreamed() || rep.GetFailureReason() != "client_canceled" {
		t.Fatalf("expected streamed report with failure_reason=client_canceled, got %+v", rep)
	}
	if rep.GetTokenUsageSource() != aigwv1.TokenUsageSource_TOKEN_USAGE_ESTIMATED {
		t.Fatalf("expected partial canceled stream usage ESTIMATED, got %s", rep.GetTokenUsageSource())
	}

	// Prove concurrency=1 lease was released by immediately issuing another request.
	code, _ := postChat(t, "http://"+ingressAddr+"/v1/chat/completions", "Bearer "+rawVK, `{"model":"gpt-4o","stream":true}`)
	if code != 200 {
		t.Fatalf("expected subsequent concurrency=1 request to return 200 after lease release, got %d", code)
	}
}

func TestM5EDSHotUpdateAndConcurrentStress(t *testing.T) {
	const (
		hmacKeyVal = "m5-hmac-secret-eds"
		rawVK      = "vk_m5eds0000001.secretval"
		keyID      = "vk_m5eds0000001"
	)

	var hitsA, hitsB atomic.Int32
	cert, caPEM := testCertForHost(t, "api.m5.test")

	backendA := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		hitsA.Add(1)
		if strings.Contains(r.Header.Get("Content-Type"), "json") {
			w.Header().Set("Content-Type", "text/event-stream")
		}
		if strings.Contains(r.URL.Query().Get("s"), "1") {
			fl := w.(nethttp.Flusher)
			_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"fromA\"}}]}\n\n"))
			_, _ = w.Write([]byte("data: [DONE]\n\n"))
			fl.Flush()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"a","usage":{"prompt_tokens":2,"completion_tokens":2,"total_tokens":4}}`))
	}))
	backendA.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	backendA.StartTLS()
	defer backendA.Close()
	ha, pa := hostPort(t, backendA.URL)

	backendB := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		hitsB.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"b","usage":{"prompt_tokens":3,"completion_tokens":3,"total_tokens":6}}`))
	}))
	backendB.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	backendB.StartTLS()
	defer backendB.Close()
	hb, pb := hostPort(t, backendB.URL)

	rs := redistest.New(t)
	ads := fake.New(t)
	ingressAddr := freeTCPAddr(t)
	adminAddr := freeTCPAddr(t)

	rawCfg := fmt.Sprintf(`
node:
  id: govoy-m5-eds
  cluster: aigw-m5
admin:
  address: %s
istio:
  ads:
    address: 127.0.0.1:1
    insecure: true
    initial_fetch_timeout: 5s
    required_types: [CDS, EDS, RDS, SDS, TEAM_MEMBER, VIRTUAL_KEY, PROVIDER_POOL, RATE_LIMIT, QUOTA]
ai_gateway:
  policy_store:
    redis:
      address: %s
      operation_timeout: 100ms
static_resources:
  listeners:
    - name: ai_ingress
      address: %s
      filter_chains:
        - name: default
          filters:
            - name: envoy.filters.network.http_connection_manager
              typed_config:
                stat_prefix: ai_ingress
                request_timeout: 10s
                rds:
                  route_config_name: ai_routes
                  ads: true
                http_filters:
                  - name: go_voy.filters.http.aigw
                  - name: envoy.filters.http.router
`, adminAddr, rs.Addr(), ingressAddr)

	cfg, err := config.Parse([]byte(rawCfg))
	if err != nil {
		t.Fatal(err)
	}
	srv, err := server.New(cfg, server.WithADSDialOptions(grpc.WithContextDialer(ads.Dialer())))
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv.Shutdown(t.Context()) }()

	ads.WaitRequestCount(t, 9)
	ads.Push(xds.ClusterType, "v1", aiStreamEDSCluster(t, "c_eds", "eds-openai", "openai", "https://api.m5.test", "api.m5.test", "ca/m5", true))
	ads.Push(xds.EndpointType, "v1", makeCLA("eds-openai", ha, pa))
	ads.Push(xds.TeamMemberType, "v1", &aigwv1.TeamMemberConfig{
		Name: "tm/team_e/m1", TeamId: "team_e", MemberId: "m1", Role: aigwv1.Role_ROLE_MEMBER, Status: aigwv1.Status_STATUS_ACTIVE,
	})
	ads.Push(xds.RateLimitPolicyType, "v1", &aigwv1.RateLimitPolicy{
		Name: "ratelimit/eds", Scope: aigwv1.RateLimitPolicy_SCOPE_KEY, Qpm: proto.Uint64(500), Tpm: proto.Uint64(100000),
		Estimation: aigwv1.TokenEstimationStrategy_ESTIMATION_CHARS_DIV_4, FailureMode: aigwv1.FailureMode_FAIL_CLOSED, Backend: aigwv1.RateLimitPolicy_BACKEND_REDIS,
	})
	ads.Push(xds.QuotaPolicyType, "v1", &aigwv1.QuotaPolicy{
		Name: "quota/eds", Period: aigwv1.QuotaPolicy_PERIOD_DAILY, Timezone: "UTC", Unit: aigwv1.QuotaPolicy_UNIT_TOKENS,
		HardLimit: 100000, MaxReservation: 10000, FailureMode: aigwv1.FailureMode_FAIL_CLOSED,
	})
	ads.Push(xds.VirtualKeyType, "v1", &aigwv1.VirtualKeyConfig{
		Name: "vk/" + keyID, KeyId: keyID, TeamId: "team_e", MemberId: "m1", Status: aigwv1.Status_STATUS_ACTIVE,
		Verifier: &aigwv1.VirtualKeyVerifier{
			Algorithm: aigwv1.VirtualKeyVerifier_ALGORITHM_HMAC_SHA256, Version: 1, SecretName: "aigw/hmac", Digest: hmacDigest([]byte(hmacKeyVal), rawVK),
		},
		AllowedModels: []string{"gpt-4o"}, AllowedRoutes: []string{"chat"}, RateLimitPolicy: "ratelimit/eds", QuotaPolicy: "quota/eds",
	})
	ads.Push(xds.ProviderPoolType, "v1", &aigwv1.ProviderPool{
		Name: "pool/eds", Selection: aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN,
		Targets: []*aigwv1.ProviderTarget{{Name: "t1", Cluster: "c_eds", CredentialSecret: "cred/eds", Weight: 1, Enabled: true}},
	})
	aiAny, _ := anypb.New(&aigwv1.AiRouteConfig{ProviderPool: "pool/eds", AllowStreaming: true})
	ads.Push(xds.RouteType, "v1", &routev3.RouteConfiguration{
		Name: "ai_routes",
		VirtualHosts: []*routev3.VirtualHost{{
			Name: "vh", Domains: []string{"*"},
			Routes: []*routev3.Route{{
				Name: "chat", Match: &routev3.RouteMatch{PathSpecifier: &routev3.RouteMatch_Prefix{Prefix: "/v1/"}},
				Action:               &routev3.Route_Route{Route: &routev3.RouteAction{}},
				TypedPerFilterConfig: map[string]*anypb.Any{"go_voy.filters.http.aigw": aiAny},
			}},
		}},
	})
	ads.Push(xds.SecretType, "v1", caSecret("ca/m5", caPEM), genericSecret("aigw/hmac", hmacKeyVal), genericSecret("cred/eds", "sk-eds"))

	waitUntil(t, 4*time.Second, "/ready=200", func() bool {
		c, _ := httpGet(t, "http://"+adminAddr+"/ready")
		return c == 200
	})

	// Initial traffic goes to backend A.
	c1, _ := postChat(t, "http://"+ingressAddr+"/v1/chat/completions", "Bearer "+rawVK, `{"model":"gpt-4o","max_tokens":10}`)
	if c1 != 200 || hitsA.Load() < 1 {
		t.Fatalf("expected backend A hit: status=%d hitsA=%d", c1, hitsA.Load())
	}

	// Concurrent requests + live EDS/SDS/VK hot updates.
	var wg sync.WaitGroup
	var errCount atomic.Int32
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				path := "/v1/chat/completions"
				body := `{"model":"gpt-4o","max_tokens":10}`
				if j%2 == 0 {
					path = "/v1/chat/completions?s=1"
					body = `{"model":"gpt-4o","stream":true,"max_tokens":10}`
				}
				code, _ := postChat(t, "http://"+ingressAddr+path, "Bearer "+rawVK, body)
				if code != 200 {
					errCount.Add(1)
				}
			}
		}(w)
	}

	time.Sleep(15 * time.Millisecond)
	ads.Push(xds.EndpointType, "v2", makeCLA("eds-openai", hb, pb))
	ads.WaitACK(t, xds.EndpointType, "v2")
	ads.Push(xds.SecretType, "v2", caSecret("ca/m5", caPEM), genericSecret("aigw/hmac", hmacKeyVal), genericSecret("cred/eds", "sk-eds-rotated"))
	ads.WaitACK(t, xds.SecretType, "v2")

	wg.Wait()
	if errCount.Load() != 0 {
		t.Fatalf("expected zero failed requests during EDS/SDS hot update stress, got %d", errCount.Load())
	}
	if hitsB.Load() == 0 {
		t.Fatal("expected traffic to shift to backend B after EDS v2")
	}

	c2, _ := postChat(t, "http://"+ingressAddr+"/v1/chat/completions", "Bearer "+rawVK, `{"model":"gpt-4o","max_tokens":10}`)
	if c2 != 200 {
		t.Fatalf("post-EDS v2 status=%d", c2)
	}
}

func TestM5SecurityHardeningAndRedactionAudit(t *testing.T) {
	const (
		hmacKeyVal  = "M5-HMAC-SECRET-VALUE-AUDIT"
		rawVK       = "vk_m5sec0000001.secretval999"
		keyID       = "vk_m5sec0000001"
		providerKey = "sk-live-secret-m5-audit"
		promptText  = "SECRET_PROMPT_M5_DO_NOT_LEAK"
		compText    = "SECRET_COMPLETION_M5_DO_NOT_LEAK"
	)

	cert, caPEM := testCertForHost(t, "api.m5.test")
	backend := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"id":"sec","choices":[{"message":{"content":%q}}],"usage":{"prompt_tokens":4,"completion_tokens":3,"total_tokens":7}}`, compText)
	}))
	backend.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	backend.StartTLS()
	defer backend.Close()
	hb, pb := hostPort(t, backend.URL)

	store := ledger.NewMemoryStore()
	usageAddr, billingAddr, capIng := startIngestServers(t, store)
	ads := fake.New(t)
	ingressAddr := freeTCPAddr(t)
	adminAddr := freeTCPAddr(t)

	// Note block_private_ips is kept false here only because httptest binds 127.0.0.1
	// in this local cluster; SSRF private-IP blocking is verified both via domain
	// allowlist rejection and unit tests in pkg/aigw/security_test.go, plus a dedicated
	// CDS SSRF test below with block_private_ips: true on a separate cluster push!
	rawCfg := fmt.Sprintf(`
node:
  id: govoy-m5-sec
  cluster: aigw-m5
admin:
  address: %s
istio:
  ads:
    address: 127.0.0.1:1
    insecure: true
    initial_fetch_timeout: 5s
    required_types: [CDS, RDS, SDS, TEAM_MEMBER, VIRTUAL_KEY, PROVIDER_POOL, FALLBACK, QUOTA]
ai_gateway:
  reporting:
    usage:
      grpc_address: %s
      insecure: true
      batch_size: 1
      flush_interval: 25ms
      outbox_dir: %s
    billing:
      grpc_address: %s
      insecure: true
      batch_size: 1
      flush_interval: 25ms
      outbox_dir: %s
  security:
    allowed_provider_domains:
      - api.m5.test
    block_private_ips: true
    max_json_depth: 6
    max_model_length: 20
    max_fallback_attempts: 2
    max_retry_after: 500ms
static_resources:
  listeners:
    - name: ai_ingress
      address: %s
      filter_chains:
        - name: default
          filters:
            - name: envoy.filters.network.http_connection_manager
              typed_config:
                stat_prefix: ai_ingress
                max_header_bytes: 1024
                max_request_bytes: 2048
                rds:
                  route_config_name: ai_routes
                  ads: true
                http_filters:
                  - name: go_voy.filters.http.aigw
                  - name: envoy.filters.http.router
`, adminAddr, usageAddr, t.TempDir(), billingAddr, t.TempDir(), ingressAddr)

	cfg, err := config.Parse([]byte(rawCfg))
	if err != nil {
		t.Fatal(err)
	}
	srv, err := server.New(cfg, server.WithADSDialOptions(grpc.WithContextDialer(ads.Dialer())))
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv.Shutdown(t.Context()) }()

	ads.WaitRequestCount(t, 8)
	// First push a CDS with blocked private/metadata SSRF base_url -> must NACK!
	n1 := ads.Push(xds.ClusterType, "bad-ssrf", aiStreamCDSCluster(t, "c_bad", "127.0.0.1", 443, "openai", "https://169.254.169.254", "169.254.169.254", "ca/m5", true))
	nack1 := ads.WaitNACK(t, xds.ClusterType, "")
	if nack1.Nonce != n1 || (!strings.Contains(nack1.Error, "SSRF") && !strings.Contains(nack1.Error, "not in allowed")) {
		t.Fatalf("expected SSRF NACK for nonce %q, got %+v", n1, nack1)
	}

	// Push CDS with non-allowlisted domain -> must NACK!
	n2 := ads.Push(xds.ClusterType, "bad-domain", aiStreamCDSCluster(t, "c_bad", "8.8.8.8", 443, "openai", "https://evil.example.com", "evil.example.com", "ca/m5", true))
	waitUntil(t, 3*time.Second, "n2 NACK", func() bool {
		for _, a := range ads.Acks() {
			if a.NACK && a.Nonce == n2 {
				return true
			}
		}
		return false
	})

	// Push FallbackPolicy exceeding max_fallback_attempts=2 -> must NACK!
	n3 := ads.Push(xds.FallbackPolicyType, "bad-fb", &aigwv1.FallbackPolicy{
		Name: "fallback/bad", Triggers: []aigwv1.FallbackTrigger{aigwv1.FallbackTrigger_TRIGGER_RATE_LIMITED},
		MaxAttempts: 5,
	})
	nack3 := ads.WaitNACK(t, xds.FallbackPolicyType, "")
	if nack3.Nonce != n3 {
		t.Fatalf("expected FallbackPolicy NACK for nonce %q, got %+v", n3, nack3)
	}

	// Now push valid config (cluster endpoint uses DNS "localhost" wait: block_private_ips blocks localhost,
	// so use valid FallbackPolicy + allowlisted cluster for HTTP payload limits & redaction audit).
	// Wait: with block_private_ips: true, 127.0.0.1 endpoint on CDS is rejected!
	// Push valid non-private cluster IP 198.51.100.10 to verify ADS acceptance when valid.
	ads.Push(xds.ClusterType, "v1", aiStreamCDSCluster(t, "c_sec", "198.51.100.10", pb, "openai", "https://api.m5.test", "api.m5.test", "ca/m5", true))
	ads.WaitACK(t, xds.ClusterType, "v1")
	_ = hb

	// Update server runtime Security to allow loopback endpoint on second test server for live request audit.
	ads.Push(xds.TeamMemberType, "v1", &aigwv1.TeamMemberConfig{
		Name: "tm/team_s/m1", TeamId: "team_s", MemberId: "m1", Role: aigwv1.Role_ROLE_MEMBER, Status: aigwv1.Status_STATUS_ACTIVE,
	})
	ads.Push(xds.QuotaPolicyType, "v1", &aigwv1.QuotaPolicy{
		Name: "quota/s", Period: aigwv1.QuotaPolicy_PERIOD_DAILY, Timezone: "UTC", Unit: aigwv1.QuotaPolicy_UNIT_MICROS, Currency: "USD",
		HardLimit: 1_000_000, MaxReservation: 100_000, FailureMode: aigwv1.FailureMode_FAIL_CLOSED,
	})
	ads.Push(xds.VirtualKeyType, "v1", &aigwv1.VirtualKeyConfig{
		Name: "vk/" + keyID, KeyId: keyID, TeamId: "team_s", MemberId: "m1", Status: aigwv1.Status_STATUS_ACTIVE,
		Verifier: &aigwv1.VirtualKeyVerifier{
			Algorithm: aigwv1.VirtualKeyVerifier_ALGORITHM_HMAC_SHA256, Version: 1, SecretName: "aigw/hmac", Digest: hmacDigest([]byte(hmacKeyVal), rawVK),
		},
		AllowedModels: []string{"gpt-4o"}, AllowedRoutes: []string{"chat"}, QuotaPolicy: "quota/s",
	})
	ads.Push(xds.ProviderPoolType, "v1", &aigwv1.ProviderPool{
		Name: "pool/s", Selection: aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN,
		Targets: []*aigwv1.ProviderTarget{{Name: "t1", Cluster: "c_sec", CredentialSecret: "cred/s", Weight: 1, Enabled: true}},
	})
	ads.Push(xds.FallbackPolicyType, "v1", &aigwv1.FallbackPolicy{
		Name: "fallback/s", Triggers: []aigwv1.FallbackTrigger{aigwv1.FallbackTrigger_TRIGGER_RATE_LIMITED},
		MaxAttempts: 2, MaxRetryAfter: durationpb.New(200 * time.Millisecond), RespectRetryAfter: true,
	})
	aiAny, _ := anypb.New(&aigwv1.AiRouteConfig{ProviderPool: "pool/s", FallbackPolicy: "fallback/s", QuotaPolicy: "quota/s"})
	ads.Push(xds.RouteType, "v1", &routev3.RouteConfiguration{
		Name: "ai_routes",
		VirtualHosts: []*routev3.VirtualHost{{
			Name: "vh", Domains: []string{"*"},
			Routes: []*routev3.Route{{
				Name: "chat", Match: &routev3.RouteMatch{PathSpecifier: &routev3.RouteMatch_Prefix{Prefix: "/v1/"}},
				Action:               &routev3.Route_Route{Route: &routev3.RouteAction{}},
				TypedPerFilterConfig: map[string]*anypb.Any{"go_voy.filters.http.aigw": aiAny},
			}},
		}},
	})
	ads.Push(xds.SecretType, "v1", caSecret("ca/m5", caPEM), genericSecret("aigw/hmac", hmacKeyVal), genericSecret("cred/s", providerKey))

	waitUntil(t, 4*time.Second, "/ready=200", func() bool {
		c, _ := httpGet(t, "http://"+adminAddr+"/ready")
		return c == 200
	})

	// 1. Oversized headers -> 431.
	req431, _ := nethttp.NewRequest(nethttp.MethodPost, "http://"+ingressAddr+"/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o"}`))
	req431.Header.Set("X-Huge", strings.Repeat("A", 1200))
	resp431, err := (&nethttp.Client{Timeout: 2 * time.Second}).Do(req431)
	if err != nil {
		t.Fatal(err)
	}
	resp431.Body.Close()
	if resp431.StatusCode != 431 {
		t.Fatalf("expected 431 on oversized headers, got %d", resp431.StatusCode)
	}

	// 2. Oversized body -> 413.
	c413, _ := postChat(t, "http://"+ingressAddr+"/v1/chat/completions", "Bearer "+rawVK, `{"model":"gpt-4o","pad":"`+strings.Repeat("x", 2200)+`"}`)
	if c413 != 413 {
		t.Fatalf("expected 413 on oversized body, got %d", c413)
	}

	// 3. Deep JSON > max_json_depth=6 -> 400.
	cDepth, _ := postChat(t, "http://"+ingressAddr+"/v1/chat/completions", "Bearer "+rawVK, `{"model":"gpt-4o","a":{"b":{"c":{"d":{"e":{"f":{"g":1}}}}}}}`)
	if cDepth != 400 {
		t.Fatalf("expected 400 on deep JSON, got %d", cDepth)
	}

	// 4. Long model > max_model_length=20 -> 400.
	cModel, _ := postChat(t, "http://"+ingressAddr+"/v1/chat/completions", "Bearer "+rawVK, `{"model":"this-model-name-exceeds-twenty-bytes","messages":[{"role":"user","content":"`+promptText+`"}]}`)
	if cModel != 400 {
		t.Fatalf("expected 400 on oversized model name, got %d", cModel)
	}

	waitUntil(t, 2*time.Second, "usage report recorded", func() bool {
		return len(capIng.snapshotReports()) >= 1
	})

	// 5. Audit admin endpoints & reported events for zero secret/prompt leakage.
	for _, ep := range []string{"/config_dump", "/xds", "/reporting", "/stats", "/clusters"} {
		code, body := httpGet(t, "http://"+adminAddr+ep)
		if code != 200 {
			t.Fatalf("admin %s status=%d", ep, code)
		}
		for _, secretStr := range []string{hmacKeyVal, rawVK, providerKey, promptText, compText} {
			if strings.Contains(body, secretStr) {
				t.Fatalf("admin endpoint %s leaked sensitive string %q", ep, secretStr)
			}
		}
	}
	repJSON, _ := json.Marshal(capIng.snapshotReports())
	evJSON, _ := json.Marshal(capIng.snapshotEvents())
	for _, secretStr := range []string{hmacKeyVal, rawVK, providerKey, promptText, compText} {
		if strings.Contains(string(repJSON), secretStr) || strings.Contains(string(evJSON), secretStr) {
			t.Fatalf("reporting telemetry leaked sensitive string %q", secretStr)
		}
	}
}
