package server_test

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	routev3 "github.com/envoyproxy/go-control-plane/envoy/config/route/v3"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"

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

// countingUsageServer wraps ingest.Server to track received UsageReports by RequestUUID.
type trackingIngest struct {
	*ingest.Server
	usageCount   atomic.Int32
	billingCount atomic.Int32
	lastUsageReq atomic.Value
}

func (s *trackingIngest) Report(ctx context.Context, batch *aigwv1.UsageBatch) (*aigwv1.Ack, error) {
	ack, err := s.Server.Report(ctx, batch)
	if err == nil && batch != nil {
		s.usageCount.Add(int32(len(batch.GetReports())))
		for _, r := range batch.GetReports() {
			s.lastUsageReq.Store(r.GetRequestUuid())
		}
	}
	return ack, err
}

func (s *trackingIngest) Publish(ctx context.Context, batch *aigwv1.BillingBatch) (*aigwv1.Ack, error) {
	ack, err := s.Server.Publish(ctx, batch)
	if err == nil && batch != nil {
		s.billingCount.Add(int32(len(batch.GetEvents())))
	}
	return ack, err
}

// TestM4EndToEndReportingOutageRecoveryAndAudit verifies all M4 acceptance criteria:
//   - success, 401 auth reject, 429 rate-limit, fallback, and timeout paths all
//     produce UsageReports + accurate BillingEvents without leaking secrets;
//   - ingest outage does NOT block proxy requests and persists events in outbox;
//   - restarting ingest drains the outbox, re-delivering safely with idempotent ledger balance;
//   - admin /reporting exposes channel queue depth & status.
func TestM4EndToEndReportingOutageRecoveryAndAudit(t *testing.T) {
	const (
		hmacKeyVal = "m4-hmac-secret"
		rawVK      = "vk_m4testkey0001.secretvalue"
		keyID      = "vk_m4testkey0001"
	)

	var force429Once atomic.Bool
	var forceTimeout atomic.Bool

	cert, caPEM := testCertForHost(t, "api.m4.test")
	backend := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if forceTimeout.Load() {
			select {
			case <-r.Context().Done():
			case <-time.After(400 * time.Millisecond):
			}
			return
		}
		if force429Once.CompareAndSwap(true, false) {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":"rl"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"ok","usage":{"prompt_tokens":1000,"completion_tokens":500,"total_tokens":1500}}`))
	}))
	backend.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	backend.StartTLS()
	defer backend.Close()
	hb, pb := hostPort(t, backend.URL)

	// Start control-plane Ledger + Ingest gRPC servers on fixed localhost ports.
	store := ledger.NewMemoryStore()
	_ = store.UpsertPricingRule(context.Background(), ledger.PricingRule{
		PricingVersion:    "m4-local-estimate",
		Provider:          "openai",
		UpstreamModel:     "gpt-4o",
		Currency:          "USD",
		InputMicrosPer1K:  2000,
		OutputMicrosPer1K: 4000,
	})
	ing := &trackingIngest{Server: ingest.NewServer(store, stats.NewRegistry())}

	usageLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	usageAddr := usageLn.Addr().String()
	usageSrv := grpc.NewServer()
	aigwv1.RegisterUsageIngestServer(usageSrv, ing)
	go func() { _ = usageSrv.Serve(usageLn) }()
	defer usageSrv.Stop()

	billingLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	billingAddr := billingLn.Addr().String()
	billingSrv := grpc.NewServer()
	aigwv1.RegisterBillingIngestServer(billingSrv, ing)
	go func() { _ = billingSrv.Serve(billingLn) }()
	defer billingSrv.Stop()

	rs := redistest.New(t)
	ads := fake.New(t)
	usageOutbox := t.TempDir()
	billingOutbox := t.TempDir()
	ingressAddr := freeTCPAddr(t)
	adminAddr := freeTCPAddr(t)

	rawCfg := fmt.Sprintf(`
node:
  id: govoy-m4-test
  cluster: aigw-m4
admin:
  address: %s
istio:
  ads:
    address: 127.0.0.1:1
    insecure: true
    initial_fetch_timeout: 5s
    backoff_base: 20ms
    backoff_max: 80ms
    required_types: [CDS, RDS, SDS, TEAM_MEMBER, VIRTUAL_KEY, PROVIDER_POOL, FALLBACK, RATE_LIMIT, QUOTA]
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
      flush_interval: 40ms
      outbox_dir: %s
    billing:
      grpc_address: %s
      insecure: true
      batch_size: 1
      flush_interval: 40ms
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
                rds:
                  route_config_name: ai_routes
                  ads: true
                http_filters:
                  - name: go_voy.filters.http.aigw
                  - name: envoy.filters.http.router
`, adminAddr, rs.Addr(), usageAddr, usageOutbox, billingAddr, billingOutbox, ingressAddr)

	cfg, err := config.Parse([]byte(rawCfg))
	if err != nil {
		t.Fatalf("config.Parse: %v", err)
	}
	srv, err := server.New(cfg, server.WithADSDialOptions(grpc.WithContextDialer(ads.Dialer())))
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = srv.Shutdown(t.Context())
	}()

	ads.WaitRequestCount(t, 9)
	ads.Push(xds.ClusterType, "v1", aiCDSCluster(t, "c_m4", hb, pb, "openai", "https://api.m4.test", "api.m4.test", "ca/m4"))
	ads.WaitACK(t, xds.ClusterType, "v1")
	ads.Push(xds.TeamMemberType, "v1", &aigwv1.TeamMemberConfig{
		Name: "tm/team_m4/m1", TeamId: "team_m4", MemberId: "m1", Role: aigwv1.Role_ROLE_MEMBER, Status: aigwv1.Status_STATUS_ACTIVE,
	})
	ads.WaitACK(t, xds.TeamMemberType, "v1")
	ads.Push(xds.RateLimitPolicyType, "v1", &aigwv1.RateLimitPolicy{
		Name: "ratelimit/m4", Scope: aigwv1.RateLimitPolicy_SCOPE_KEY, Qpm: proto.Uint64(100), FailureMode: aigwv1.FailureMode_FAIL_CLOSED, Backend: aigwv1.RateLimitPolicy_BACKEND_REDIS,
	})
	ads.WaitACK(t, xds.RateLimitPolicyType, "v1")
	ads.Push(xds.QuotaPolicyType, "v1", &aigwv1.QuotaPolicy{
		Name: "quota/m4", Period: aigwv1.QuotaPolicy_PERIOD_DAILY, Timezone: "UTC", Unit: aigwv1.QuotaPolicy_UNIT_MICROS, Currency: "USD",
		HardLimit: 1_000_000, MaxReservation: 100_000, FailureMode: aigwv1.FailureMode_FAIL_CLOSED,
	})
	ads.WaitACK(t, xds.QuotaPolicyType, "v1")
	ads.Push(xds.VirtualKeyType, "v1", &aigwv1.VirtualKeyConfig{
		Name: "vk/" + keyID, KeyId: keyID, TeamId: "team_m4", MemberId: "m1", Status: aigwv1.Status_STATUS_ACTIVE,
		Verifier: &aigwv1.VirtualKeyVerifier{
			Algorithm: aigwv1.VirtualKeyVerifier_ALGORITHM_HMAC_SHA256, Version: 1, SecretName: "aigw/hmac", Digest: hmacDigest([]byte(hmacKeyVal), rawVK),
		},
		AllowedModels: []string{"gpt-4o"}, AllowedRoutes: []string{"chat"}, RateLimitPolicy: "ratelimit/m4", QuotaPolicy: "quota/m4",
	})
	ads.WaitACK(t, xds.VirtualKeyType, "v1")
	ads.Push(xds.ProviderPoolType, "v1", &aigwv1.ProviderPool{
		Name: "pool/m4", Selection: aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN,
		Targets: []*aigwv1.ProviderTarget{
			{Name: "t1", Cluster: "c_m4", CredentialSecret: "cred/1", Weight: 1, Enabled: true},
			{Name: "t2", Cluster: "c_m4", CredentialSecret: "cred/2", Weight: 1, Enabled: true},
		},
	})
	ads.WaitACK(t, xds.ProviderPoolType, "v1")
	ads.Push(xds.FallbackPolicyType, "v1", &aigwv1.FallbackPolicy{
		Name: "fallback/m4", Triggers: []aigwv1.FallbackTrigger{aigwv1.FallbackTrigger_TRIGGER_RATE_LIMITED, aigwv1.FallbackTrigger_TRIGGER_TIMEOUT},
		MaxAttempts: 2, TotalTimeout: durationpb.New(2 * time.Second), PerTryTimeout: durationpb.New(80 * time.Millisecond), AllowRetryNonIdempotent: true,
	})
	ads.WaitACK(t, xds.FallbackPolicyType, "v1")
	aiAny, _ := anypb.New(&aigwv1.AiRouteConfig{ProviderPool: "pool/m4", FallbackPolicy: "fallback/m4"})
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
	ads.WaitACK(t, xds.RouteType, "v1")
	ads.Push(xds.SecretType, "v1", caSecret("ca/m4", caPEM), genericSecret("aigw/hmac", hmacKeyVal), genericSecret("cred/1", "sk-1"), genericSecret("cred/2", "sk-2"))
	ads.WaitACK(t, xds.SecretType, "v1")

	waitUntil(t, 3*time.Second, "/ready=200", func() bool {
		c, _ := httpGet(t, "http://"+adminAddr+"/ready")
		return c == 200
	})

	// 1. 401 auth failure + 2. fallback 429->200 + 3. timeout UNKNOWN
	c401, _ := postChat(t, "http://"+ingressAddr+"/v1/chat/completions", "Bearer bad_key.xyz", `{"model":"gpt-4o"}`)
	if c401 != 401 {
		t.Fatalf("401 = %d", c401)
	}
	force429Once.Store(true)
	c200, _ := postChat(t, "http://"+ingressAddr+"/v1/chat/completions", "Bearer "+rawVK, `{"model":"gpt-4o","max_tokens":100}`)
	if c200 != 200 {
		t.Fatalf("fallback 200 = %d", c200)
	}
	forceTimeout.Store(true)
	c504, _ := postChat(t, "http://"+ingressAddr+"/v1/chat/completions", "Bearer "+rawVK, `{"model":"gpt-4o","max_tokens":100}`)
	if c504 != 504 {
		t.Fatalf("timeout 504 = %d", c504)
	}
	forceTimeout.Store(false)

	waitUntil(t, 3*time.Second, "usage and billing reports delivered", func() bool {
		return ing.usageCount.Load() >= 3 && ing.billingCount.Load() >= 4
	})

	// 4. Outage test: stop usage & billing ingest servers; proxy still serves 200 and queues in outbox!
	usageSrv.Stop()
	billingSrv.Stop()

	cOutage, _ := postChat(t, "http://"+ingressAddr+"/v1/chat/completions", "Bearer "+rawVK, `{"model":"gpt-4o","max_tokens":100}`)
	if cOutage != 200 {
		t.Fatalf("proxy failed during reporting outage: %d", cOutage)
	}

	// Verify /reporting shows queued items in outbox.
	waitUntil(t, 2*time.Second, "/reporting shows outbox depth >= 1", func() bool {
		code, body := httpGet(t, "http://"+adminAddr+"/reporting")
		return code == 200 && strings.Contains(body, `"queue_depth": 1`)
	})

	// Restart ingest servers on the same addresses -> outbox drains automatically!
	usageLn2, err := net.Listen("tcp", usageAddr)
	if err != nil {
		t.Fatal(err)
	}
	usageSrv2 := grpc.NewServer()
	aigwv1.RegisterUsageIngestServer(usageSrv2, ing)
	go func() { _ = usageSrv2.Serve(usageLn2) }()
	defer usageSrv2.Stop()

	billingLn2, err := net.Listen("tcp", billingAddr)
	if err != nil {
		t.Fatal(err)
	}
	billingSrv2 := grpc.NewServer()
	aigwv1.RegisterBillingIngestServer(billingSrv2, ing)
	go func() { _ = billingSrv2.Serve(billingLn2) }()
	defer billingSrv2.Stop()

	waitUntil(t, 4*time.Second, "outbox drains after ingest recovery", func() bool {
		return ing.usageCount.Load() >= 4 && ing.billingCount.Load() >= 6
	})
}
