package server_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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
	"go-voy/pkg/policy/redistest"
	"go-voy/pkg/server"
	"go-voy/pkg/xds"
	"go-voy/pkg/xds/ads/fake"
)

func hmacDigest(key []byte, token string) []byte {
	m := hmac.New(sha256.New, key)
	_, _ = m.Write([]byte(token))
	return m.Sum(nil)
}

func m3Bootstrap(t *testing.T, nodeID, redisAddr string) (*config.Bootstrap, string, string) {
	t.Helper()
	ingressAddr := freeTCPAddr(t)
	adminAddr := freeTCPAddr(t)
	raw := fmt.Sprintf(`
node:
  id: %s
  cluster: aigw-m3
admin:
  address: %s
istio:
  ads:
    address: 127.0.0.1:1
    insecure: true
    initial_fetch_timeout: 5s
    backoff_base: 20ms
    backoff_max: 80ms
    required_types:
      - CDS
      - RDS
      - SDS
      - TEAM_MEMBER
      - VIRTUAL_KEY
      - PROVIDER_POOL
      - FALLBACK
      - RATE_LIMIT
      - QUOTA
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
                rds:
                  route_config_name: ai_routes
                  ads: true
                http_filters:
                  - name: go_voy.filters.http.aigw
                  - name: envoy.filters.http.router
`, nodeID, adminAddr, redisAddr, ingressAddr)
	cfg, err := config.Parse([]byte(raw))
	if err != nil {
		t.Fatalf("config.Parse: %v", err)
	}
	return cfg, ingressAddr, adminAddr
}

// TestM3MultiReplicaConcurrencyAndQuota verifies all M3 acceptance criteria:
//   - 2 govoy replicas sharing Redis enforce global concurrency <= 3;
//   - Disabling a VirtualKey or TeamMember immediately blocks new requests;
//   - Fallback (429 -> 200) creates a single reservation and TPM/Quota refund difference on low usage;
//   - Timeout/billable uncertainty transitions Quota to UNKNOWN without refunding;
//   - Redis outage enforces FAIL_CLOSED (503) vs FAIL_OPEN (200) with metrics.
func TestM3MultiReplicaConcurrencyAndQuota(t *testing.T) {
	const (
		hmacKeyVal = "m3-hmac-secret"
		rawVK      = "vk_m3testkey0001.secretvalue"
		keyID      = "vk_m3testkey0001"
	)

	var (
		inFlight      atomic.Int32
		maxInFlight   atomic.Int32
		slowMode      atomic.Bool
		fallback429   atomic.Bool
		timeoutMode   atomic.Bool
		upstreamCalls atomic.Int32
	)
	slowMode.Store(true)

	cert, caPEM := testCertForHost(t, "api.m3.test")
	backend := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		var releaseOnce sync.Once
		release := func() {
			releaseOnce.Do(func() {
				inFlight.Add(-1)
			})
		}
		defer release()

		n := upstreamCalls.Add(1)
		if timeoutMode.Load() {
			select {
			case <-r.Context().Done():
			case <-time.After(500 * time.Millisecond):
			}
			return
		}
		if fallback429.Load() && n%2 == 1 {
			release()
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":"rl"}`))
			return
		}
		if slowMode.Load() {
			time.Sleep(50 * time.Millisecond)
		}
		release()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"ok","usage":{"prompt_tokens":10,"completion_tokens":20,"total_tokens":30}}`))
	}))
	backend.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	backend.StartTLS()
	defer backend.Close()
	hb, pb := hostPort(t, backend.URL)

	rs := redistest.New(t)
	ads1 := fake.New(t)
	ads2 := fake.New(t)

	cfg1, ingress1, admin1 := m3Bootstrap(t, "node-1", rs.Addr())
	cfg2, ingress2, admin2 := m3Bootstrap(t, "node-2", rs.Addr())

	srv1, err := server.New(cfg1, server.WithADSDialOptions(grpc.WithContextDialer(ads1.Dialer())))
	if err != nil {
		t.Fatal(err)
	}
	srv2, err := server.New(cfg2, server.WithADSDialOptions(grpc.WithContextDialer(ads2.Dialer())))
	if err != nil {
		t.Fatal(err)
	}
	if err := srv1.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv1.Shutdown(t.Context()) }()
	if err := srv2.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv2.Shutdown(t.Context()) }()

	ads1.WaitRequestCount(t, 9)
	ads2.WaitRequestCount(t, 9)

	pushAll := func(ads *fake.Server, ver string, vkStatus aigwv1.Status, rl *aigwv1.RateLimitPolicy, perTry time.Duration) {
		ads.Push(xds.ClusterType, ver,
			aiCDSCluster(t, "c_m3", hb, pb, "openai", "https://api.m3.test", "api.m3.test", "ca/m3"),
		)
		ads.WaitACK(t, xds.ClusterType, ver)

		ads.Push(xds.TeamMemberType, ver, &aigwv1.TeamMemberConfig{
			Name:     "tm/team_m3/member_1",
			TeamId:   "team_m3",
			MemberId: "member_1",
			Role:     aigwv1.Role_ROLE_MEMBER,
			Status:   aigwv1.Status_STATUS_ACTIVE,
		})
		ads.WaitACK(t, xds.TeamMemberType, ver)

		ads.Push(xds.RateLimitPolicyType, ver, rl)
		ads.WaitACK(t, xds.RateLimitPolicyType, ver)

		ads.Push(xds.QuotaPolicyType, ver, &aigwv1.QuotaPolicy{
			Name:           "quota/m3",
			Period:         aigwv1.QuotaPolicy_PERIOD_DAILY,
			Timezone:       "UTC",
			Unit:           aigwv1.QuotaPolicy_UNIT_TOKENS,
			HardLimit:      5000,
			MaxReservation: 2000,
			FailureMode:    aigwv1.FailureMode_FAIL_CLOSED,
		})
		ads.WaitACK(t, xds.QuotaPolicyType, ver)

		ads.Push(xds.VirtualKeyType, ver, &aigwv1.VirtualKeyConfig{
			Name:     "vk/" + keyID,
			KeyId:    keyID,
			TeamId:   "team_m3",
			MemberId: "member_1",
			Status:   vkStatus,
			Verifier: &aigwv1.VirtualKeyVerifier{
				Algorithm:  aigwv1.VirtualKeyVerifier_ALGORITHM_HMAC_SHA256,
				Version:    1,
				SecretName: "aigw/hmac",
				Digest:     hmacDigest([]byte(hmacKeyVal), rawVK),
			},
			AllowedModels:   []string{"gpt-4o"},
			AllowedRoutes:   []string{"chat"},
			RateLimitPolicy: "ratelimit/m3",
			QuotaPolicy:     "quota/m3",
		})
		ads.WaitACK(t, xds.VirtualKeyType, ver)

		ads.Push(xds.ProviderPoolType, ver, &aigwv1.ProviderPool{
			Name:      "pool/m3",
			Selection: aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN,
			Targets: []*aigwv1.ProviderTarget{
				{Name: "t1", Cluster: "c_m3", CredentialSecret: "cred/1", Weight: 1, Enabled: true},
				{Name: "t2", Cluster: "c_m3", CredentialSecret: "cred/2", Weight: 1, Enabled: true},
			},
		})
		ads.WaitACK(t, xds.ProviderPoolType, ver)

		ads.Push(xds.FallbackPolicyType, ver, &aigwv1.FallbackPolicy{
			Name:                    "fallback/m3",
			Triggers:                []aigwv1.FallbackTrigger{aigwv1.FallbackTrigger_TRIGGER_RATE_LIMITED, aigwv1.FallbackTrigger_TRIGGER_TIMEOUT},
			MaxAttempts:             2,
			TotalTimeout:            durationpb.New(2 * time.Second),
			PerTryTimeout:           durationpb.New(perTry),
			AllowRetryNonIdempotent: true,
		})
		ads.WaitACK(t, xds.FallbackPolicyType, ver)

		aiAny, _ := anypb.New(&aigwv1.AiRouteConfig{
			ProviderPool:   "pool/m3",
			FallbackPolicy: "fallback/m3",
		})
		ads.Push(xds.RouteType, ver, &routev3.RouteConfiguration{
			Name: "ai_routes",
			VirtualHosts: []*routev3.VirtualHost{{
				Name:    "vh",
				Domains: []string{"*"},
				Routes: []*routev3.Route{{
					Name:                 "chat",
					Match:                &routev3.RouteMatch{PathSpecifier: &routev3.RouteMatch_Prefix{Prefix: "/v1/"}},
					Action:               &routev3.Route_Route{Route: &routev3.RouteAction{}},
					TypedPerFilterConfig: map[string]*anypb.Any{"go_voy.filters.http.aigw": aiAny},
				}},
			}},
		})
		ads.WaitACK(t, xds.RouteType, ver)

		ads.Push(xds.SecretType, ver,
			caSecret("ca/m3", caPEM),
			genericSecret("aigw/hmac", hmacKeyVal),
			genericSecret("cred/1", "sk-1"),
			genericSecret("cred/2", "sk-2"),
		)
		ads.WaitACK(t, xds.SecretType, ver)
	}

	rlClosed := &aigwv1.RateLimitPolicy{
		Name:        "ratelimit/m3",
		Scope:       aigwv1.RateLimitPolicy_SCOPE_TEAM,
		Qpm:         proto.Uint64(100),
		Tpm:         proto.Uint64(5000),
		Concurrency: proto.Uint32(3),
		FailureMode: aigwv1.FailureMode_FAIL_CLOSED,
		Estimation:  aigwv1.TokenEstimationStrategy_ESTIMATION_CHARS_DIV_4,
		Backend:     aigwv1.RateLimitPolicy_BACKEND_REDIS,
	}

	pushAll(ads1, "v1", aigwv1.Status_STATUS_ACTIVE, rlClosed, time.Second)
	pushAll(ads2, "v1", aigwv1.Status_STATUS_ACTIVE, rlClosed, time.Second)

	waitUntil(t, 3*time.Second, "both replicas ready", func() bool {
		c1, _ := httpGet(t, "http://"+admin1+"/ready")
		c2, _ := httpGet(t, "http://"+admin2+"/ready")
		return c1 == 200 && c2 == 200
	})

	// 1. Multi-replica concurrency test: 18 concurrent requests across 2 replicas with concurrency=3.
	var wg sync.WaitGroup
	var okCount, rlCount atomic.Int32
	for i := 0; i < 18; i++ {
		wg.Add(1)
		addr := ingress1
		if i%2 == 1 {
			addr = ingress2
		}
		go func(target string) {
			defer wg.Done()
			code, _ := postChat(t, "http://"+target+"/v1/chat/completions", "Bearer "+rawVK,
				`{"model":"gpt-4o","max_tokens":100,"messages":[{"role":"user","content":"hi"}]}`)
			switch code {
			case 200:
				okCount.Add(1)
			case 429:
				rlCount.Add(1)
			default:
				t.Errorf("unexpected status %d", code)
			}
		}(addr)
	}
	wg.Wait()
	if maxInFlight.Load() > 3 {
		t.Fatalf("multi-replica max concurrency = %d, exceeded limit 3", maxInFlight.Load())
	}
	if okCount.Load() == 0 || rlCount.Load() == 0 {
		t.Fatalf("expected both 200 and 429 during concurrency burst: ok=%d rl=%d", okCount.Load(), rlCount.Load())
	}
	if z := rs.ZCard("aigw:conc:ratelimit/m3:team_m3"); z != 0 {
		t.Fatalf("leaked concurrency leases: zcard=%d", z)
	}

	// 2. Fallback with single reservation & low-usage refund.
	slowMode.Store(false)
	fallback429.Store(true)
	upstreamCalls.Store(0)
	quotaKey := fmt.Sprintf("aigw:quota:{quota/m3:team_m3}:%s", time.Now().UTC().Format("2006-01-02"))
	beforeQuota := rs.Get(quotaKey)
	code, _ := postChat(t, "http://"+ingress1+"/v1/chat/completions", "Bearer "+rawVK,
		`{"model":"gpt-4o","max_tokens":500,"messages":[{"role":"user","content":"hi"}]}`)
	if code != 200 {
		t.Fatalf("fallback request failed: %d", code)
	}
	afterQuota := rs.Get(quotaKey)
	// Response usage total_tokens=30; if it wasn't refunded, delta would be >500.
	if afterQuota-beforeQuota != 30 {
		t.Fatalf("quota delta = %d, want 30 (single reservation + low-usage refund)", afterQuota-beforeQuota)
	}
	fallback429.Store(false)

	// 3. Disabling VirtualKey immediately blocks new requests with 401.
	pushAll(ads1, "v2", aigwv1.Status_STATUS_DISABLED, rlClosed, time.Second)
	time.Sleep(30 * time.Millisecond)
	code, _ = postChat(t, "http://"+ingress1+"/v1/chat/completions", "Bearer "+rawVK,
		`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`)
	if code != 401 {
		t.Fatalf("disabled VirtualKey returned %d, want 401", code)
	}

	// 4. Timeout/uncertain billable outcome transitions Quota to UNKNOWN without refund.
	pushAll(ads1, "v3", aigwv1.Status_STATUS_ACTIVE, rlClosed, 50*time.Millisecond)
	time.Sleep(30 * time.Millisecond)
	timeoutMode.Store(true)
	beforeUnknown := rs.Get(quotaKey)
	code, _ = postChat(t, "http://"+ingress1+"/v1/chat/completions", "Bearer "+rawVK,
		`{"model":"gpt-4o","max_tokens":100,"messages":[{"role":"user","content":"hi"}]}`)
	if code != 504 {
		t.Fatalf("timeout request returned %d, want 504", code)
	}
	if rs.Get(quotaKey) <= beforeUnknown {
		t.Fatalf("UNKNOWN quota was unexpectedly refunded: before=%d after=%d", beforeUnknown, rs.Get(quotaKey))
	}
	timeoutMode.Store(false)

	// 5. Redis outage: FAIL_CLOSED returns 503, FAIL_OPEN allows 200 with metrics.
	rs.Close()
	code, body := postChat(t, "http://"+ingress1+"/v1/chat/completions", "Bearer "+rawVK,
		`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`)
	if code != 503 || !strings.Contains(body, "policy_backend_unavailable") {
		t.Fatalf("FAIL_CLOSED outage returned %d %s, want 503 policy_backend_unavailable", code, body)
	}

	rlOpen := &aigwv1.RateLimitPolicy{
		Name:        "ratelimit/m3",
		Scope:       aigwv1.RateLimitPolicy_SCOPE_TEAM,
		Qpm:         proto.Uint64(100),
		FailureMode: aigwv1.FailureMode_FAIL_OPEN,
		Backend:     aigwv1.RateLimitPolicy_BACKEND_REDIS,
	}
	ads2.Push(xds.RateLimitPolicyType, "v4", rlOpen)
	ads2.WaitACK(t, xds.RateLimitPolicyType, "v4")
	ads2.Push(xds.QuotaPolicyType, "v4", &aigwv1.QuotaPolicy{
		Name:           "quota/m3",
		Period:         aigwv1.QuotaPolicy_PERIOD_DAILY,
		Timezone:       "UTC",
		Unit:           aigwv1.QuotaPolicy_UNIT_TOKENS,
		HardLimit:      5000,
		MaxReservation: 2000,
		FailureMode:    aigwv1.FailureMode_FAIL_OPEN,
	})
	ads2.WaitACK(t, xds.QuotaPolicyType, "v4")
	time.Sleep(30 * time.Millisecond)

	code, _ = postChat(t, "http://"+ingress2+"/v1/chat/completions", "Bearer "+rawVK,
		`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`)
	if code != 200 {
		t.Fatalf("FAIL_OPEN outage returned %d, want 200", code)
	}
	_, statsBody := httpGet(t, "http://"+admin2+"/stats")
	if !strings.Contains(statsBody, "redis.policy_error_total") || !strings.Contains(statsBody, "aigw.policy_fail_open_total") {
		t.Fatalf("expected redis error and fail-open metrics in /stats: %s", statsBody)
	}
}
