package server_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	nethttp "net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/durationpb"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/config"
	"go-voy/pkg/server"
	"go-voy/pkg/xds"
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

func testCertForHost(t *testing.T, dnsName string) (tls.Certificate, []byte) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: dnsName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              []string{dnsName},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, _ := x509.MarshalECPrivateKey(priv)
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return cert, certPEM
}

func httpGet(t *testing.T, u string) (int, string) {
	t.Helper()
	client := &nethttp.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(u)
	if err != nil {
		t.Fatalf("GET %s: %v", u, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func postChat(t *testing.T, u, auth, body string) (int, string) {
	t.Helper()
	req, err := nethttp.NewRequest(nethttp.MethodPost, u, bytes.NewBufferString(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	client := &nethttp.Client{Timeout: 3 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", u, err)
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

func hmacDigest(secret, token string) []byte {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(token))
	return mac.Sum(nil)
}

// TestDeltaADSHotRouteClusterEDSAndSameFrameReplacement verifies:
//   - single-TypeURL Delta ADS routing & /ready gating;
//   - EDS hot endpoint switching without restarting go-voy;
//   - same-frame cluster replacement (add new + switch route + remove old) under
//     concurrent traffic produces zero 503 errors.
func TestDeltaADSHotRouteClusterEDSAndSameFrameReplacement(t *testing.T) {
	b1 := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		_, _ = w.Write([]byte("backend-1:" + r.URL.Path))
	}))
	defer b1.Close()
	b2 := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		_, _ = w.Write([]byte("backend-2:" + r.URL.Path))
	}))
	defer b2.Close()

	h1, p1 := hostPort(t, b1.URL)
	h2, p2 := hostPort(t, b2.URL)

	deltaSrv := newDeltaTestServer(t)
	ingressAddr := freeTCPAddr(t)
	adminAddr := freeTCPAddr(t)

	rawCfg := fmt.Sprintf(`
node:
  id: govoy-delta-1
  cluster: prod
admin:
  address: %s
istio:
  ads:
    address: 127.0.0.1:18000
    insecure: true
    initial_fetch_timeout: 5s
    backoff_base: 10ms
    backoff_max: 100ms
static_resources:
  listeners:
    - name: http_in
      address: %s
      filter_chains:
        - name: default
          filters:
            - name: envoy.filters.network.http_connection_manager
              typed_config:
                stat_prefix: http_in
                rds:
                  route_config_name: main_routes
                  ads: true
                http_filters:
                  - name: envoy.filters.http.router
`, adminAddr, ingressAddr)

	cfg, err := config.Parse([]byte(rawCfg))
	if err != nil {
		t.Fatalf("config.Parse: %v", err)
	}
	srv, err := server.New(cfg, server.WithADSDialOptions(grpc.WithContextDialer(deltaSrv.Dialer())))
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("server.Start: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	// Before first Delta frame, /ready must be 503.
	code, _ := httpGet(t, "http://"+adminAddr+"/ready")
	if code != nethttp.StatusServiceUnavailable {
		t.Fatalf("expected 503 before initial sync, got %d", code)
	}

	deltaSrv.WaitStreamCount(t, 1)

	// Push EDS Cluster + Endpoint + Route in ONE Delta frame.
	n1 := deltaSrv.Push(t, []*aigwv1.Resource{
		{
			Key: xds.ClusterKey("svc-a"),
			Kind: &aigwv1.Resource_Cluster{Cluster: &aigwv1.ClusterResource{
				Name:           "svc-a",
				DiscoveryType:  "EDS",
				EdsServiceName: "svc-a",
				ConnectTimeout: durationpb.New(time.Second),
			}},
		},
		{
			Key: xds.EndpointKey("svc-a"),
			Kind: &aigwv1.Resource_Endpoint{Endpoint: &aigwv1.EndpointResource{
				ClusterName: "svc-a",
				Endpoints:   []*aigwv1.SocketEndpoint{{Address: h1, Port: p1, Weight: 1, Enabled: true}},
			}},
		},
		{
			Key: xds.RouteKey("main_routes", "default", "api"),
			Kind: &aigwv1.Resource_Route{Route: &aigwv1.RouteResource{
				Name:            "api",
				RouteConfigName: "main_routes",
				VhostName:       "default",
				Domains:         []string{"*"},
				Order:           0,
				Match:           &aigwv1.RouteMatch{Prefix: "/api"},
				Cluster:         "svc-a",
				Timeout:         durationpb.New(2 * time.Second),
			}},
		},
	}, nil)
	deltaSrv.WaitACK(t, n1)

	waitUntil(t, 3*time.Second, "/ready 200", func() bool {
		c, _ := httpGet(t, "http://"+adminAddr+"/ready")
		return c == nethttp.StatusOK
	})

	code, body := httpGet(t, "http://"+ingressAddr+"/api/hello")
	if code != 200 || body != "backend-1:/api/hello" {
		t.Fatalf("expected 200 backend-1:/api/hello, got %d %q", code, body)
	}

	// EDS hot update: push ONLY EndpointResource pointing to backend-2.
	n2 := deltaSrv.Push(t, []*aigwv1.Resource{
		{
			Key: xds.EndpointKey("svc-a"),
			Kind: &aigwv1.Resource_Endpoint{Endpoint: &aigwv1.EndpointResource{
				ClusterName: "svc-a",
				Endpoints:   []*aigwv1.SocketEndpoint{{Address: h2, Port: p2, Weight: 1, Enabled: true}},
			}},
		},
	}, nil)
	deltaSrv.WaitACK(t, n2)

	code, body = httpGet(t, "http://"+ingressAddr+"/api/eds")
	if code != 200 || body != "backend-2:/api/eds" {
		t.Fatalf("expected 200 backend-2:/api/eds after EDS update, got %d %q", code, body)
	}

	// Same-frame replacement under live traffic: add svc-b, switch route -> svc-b, remove svc-a!
	stopLoad := make(chan struct{})
	var loadErrs atomic.Int64
	var loadReqs atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cli := &nethttp.Client{Timeout: time.Second}
			for {
				select {
				case <-stopLoad:
					return
				default:
					resp, err := cli.Get("http://" + ingressAddr + "/api/load")
					if err != nil {
						loadErrs.Add(1)
						continue
					}
					_, _ = io.ReadAll(resp.Body)
					_ = resp.Body.Close()
					loadReqs.Add(1)
					if resp.StatusCode != 200 {
						loadErrs.Add(1)
					}
				}
			}
		}()
	}

	time.Sleep(30 * time.Millisecond)
	n3 := deltaSrv.Push(t, []*aigwv1.Resource{
		{
			Key: xds.ClusterKey("svc-b"),
			Kind: &aigwv1.Resource_Cluster{Cluster: &aigwv1.ClusterResource{
				Name:           "svc-b",
				DiscoveryType:  "STATIC",
				ConnectTimeout: durationpb.New(time.Second),
				StaticEndpoints: []*aigwv1.SocketEndpoint{{Address: h1, Port: p1, Weight: 1, Enabled: true}},
			}},
		},
		{
			Key: xds.RouteKey("main_routes", "default", "api"),
			Kind: &aigwv1.Resource_Route{Route: &aigwv1.RouteResource{
				Name:            "api",
				RouteConfigName: "main_routes",
				VhostName:       "default",
				Domains:         []string{"*"},
				Order:           0,
				Match:           &aigwv1.RouteMatch{Prefix: "/api"},
				Cluster:         "svc-b",
				Timeout:         durationpb.New(2 * time.Second),
			}},
		},
	}, []string{xds.ClusterKey("svc-a"), xds.EndpointKey("svc-a")})
	deltaSrv.WaitACK(t, n3)
	time.Sleep(50 * time.Millisecond)
	close(stopLoad)
	wg.Wait()

	if loadErrs.Load() != 0 {
		t.Fatalf("expected 0 errors during same-frame cluster replacement, got %d (out of %d reqs)", loadErrs.Load(), loadReqs.Load())
	}

	// Verify admin /xds exposes Delta state.
	code, xdsJSON := httpGet(t, "http://"+adminAddr+"/xds")
	if code != 200 || !strings.Contains(xdsJSON, string(xds.ResourceType)) {
		t.Fatalf("unexpected /xds output: code=%d body=%s", code, xdsJSON)
	}
}

// TestDeltaADSErrorIsolationFailClosedAndReconnect verifies:
//   - invalid RateLimitPolicy is isolated (NACKed, excluded from known_resources),
//     while valid Cluster/Pool/VirtualKey/Route still apply;
//   - requests referencing the missing RateLimitPolicy Fail-Closed (503) rather
//     than bypassing rate limiting;
//   - pushing a valid RateLimitPolicy immediately unblocks traffic (200);
//   - stream kill triggers fast reconnect carrying exact initial_resource_versions.
func TestDeltaADSErrorIsolationFailClosedAndReconnect(t *testing.T) {
	const (
		hmacKey   = "test-hmac-secret-32-bytes-long!!"
		vkID      = "vk_delta001"
		vkToken   = "vk_delta001.secretpart"
		apiKey1   = "sk-provider-v1"
		apiKey2   = "sk-provider-v2"
	)

	cert, caPEM := testCertForHost(t, "api.openai.test")
	var lastAuth atomic.Value
	upstreamSrv := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		lastAuth.Store(r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"cmpl-1","object":"chat.completion","model":"gpt-4o","choices":[{"index":0,"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":5,"completion_tokens":2,"total_tokens":7}}`))
	}))
	upstreamSrv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	upstreamSrv.StartTLS()
	defer upstreamSrv.Close()
	uh, up := hostPort(t, upstreamSrv.URL)

	deltaSrv := newDeltaTestServer(t)
	ingressAddr := freeTCPAddr(t)
	adminAddr := freeTCPAddr(t)

	rawCfg := fmt.Sprintf(`
node:
  id: govoy-fc-1
  cluster: prod
admin:
  address: %s
ai_gateway:
  security:
    allowed_provider_domains: ["api.openai.test"]
    block_private_ips: false
istio:
  ads:
    address: 127.0.0.1:18000
    insecure: true
    initial_fetch_timeout: 5s
    backoff_base: 10ms
    backoff_max: 100ms
static_resources:
  listeners:
    - name: ai_in
      address: %s
      filter_chains:
        - name: default
          filters:
            - name: envoy.filters.network.http_connection_manager
              typed_config:
                stat_prefix: ai_in
                rds:
                  route_config_name: ai_routes
                  ads: true
                http_filters:
                  - name: go_voy.filters.http.aigw
                  - name: envoy.filters.http.router
`, adminAddr, ingressAddr)

	cfg, err := config.Parse([]byte(rawCfg))
	if err != nil {
		t.Fatalf("config.Parse: %v", err)
	}
	srv, err := server.New(cfg, server.WithADSDialOptions(grpc.WithContextDialer(deltaSrv.Dialer())))
	if err != nil {
		t.Fatalf("server.New: %v", err)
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

	// Push valid secrets, cluster, pool, team_member, virtual_key, route + 1 INVALID RateLimitPolicy (qpm=0).
	zeroQPM := uint64(0)
	n1 := deltaSrv.Push(t, []*aigwv1.Resource{
		{
			Key: xds.SecretKey("sds/ca"),
			Kind: &aigwv1.Resource_Secret{Secret: &aigwv1.SecretResource{
				Name:         "sds/ca",
				Kind:         aigwv1.SecretResource_KIND_VALIDATION_CONTEXT,
				TrustedCaPem: caPEM,
			}},
		},
		{
			Key: xds.SecretKey("sds/openai-key"),
			Kind: &aigwv1.Resource_Secret{Secret: &aigwv1.SecretResource{
				Name:          "sds/openai-key",
				Kind:          aigwv1.SecretResource_KIND_GENERIC,
				GenericSecret: []byte(apiKey1),
			}},
		},
		{
			Key: xds.SecretKey("sds/vk-hmac"),
			Kind: &aigwv1.Resource_Secret{Secret: &aigwv1.SecretResource{
				Name:          "sds/vk-hmac",
				Kind:          aigwv1.SecretResource_KIND_GENERIC,
				GenericSecret: []byte(hmacKey),
			}},
		},
		{
			Key: xds.ClusterKey("openai"),
			Kind: &aigwv1.Resource_Cluster{Cluster: &aigwv1.ClusterResource{
				Name:                "openai",
				DiscoveryType:       "STATIC",
				ConnectTimeout:      durationpb.New(2 * time.Second),
				TlsEnabled:          true,
				TlsSni:              "api.openai.test",
				TlsValidationSecret: "sds/ca",
				StaticEndpoints:     []*aigwv1.SocketEndpoint{{Address: uh, Port: up, Weight: 1, Enabled: true}},
				Provider: &aigwv1.ProviderClusterConfig{
					Provider:          "openai",
					BaseUrl:           "https://api.openai.test",
					ApiStyle:          aigwv1.ApiStyle_API_STYLE_OPENAI_CHAT_COMPLETIONS,
					SupportsStreaming: true,
				},
			}},
		},
		{
			Key: xds.PoolKey("openai"),
			Kind: &aigwv1.Resource_ProviderPool{ProviderPool: &aigwv1.ProviderPool{
				Name:      "pool/openai",
				Selection: aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN,
				Targets: []*aigwv1.ProviderTarget{{
					Name:             "primary",
					Cluster:          "openai",
					CredentialSecret: "sds/openai-key",
					Weight:           1,
					Enabled:          true,
				}},
			}},
		},
		{
			Key: xds.TeamMemberKey("team1", "m1"),
			Kind: &aigwv1.Resource_TeamMember{TeamMember: &aigwv1.TeamMemberConfig{
				Name:     "tm/team1/m1",
				TeamId:   "team1",
				MemberId: "m1",
				Role:     aigwv1.Role_ROLE_MEMBER,
				Status:   aigwv1.Status_STATUS_ACTIVE,
			}},
		},
		{
			Key: xds.VirtualKeyKey(vkID),
			Kind: &aigwv1.Resource_VirtualKey{VirtualKey: &aigwv1.VirtualKeyConfig{
				Name:     "vk/" + vkID,
				KeyId:    vkID,
				TeamId:   "team1",
				MemberId: "m1",
				Status:   aigwv1.Status_STATUS_ACTIVE,
				Verifier: &aigwv1.VirtualKeyVerifier{
					Algorithm:  aigwv1.VirtualKeyVerifier_ALGORITHM_HMAC_SHA256,
					Version:    1,
					SecretName: "sds/vk-hmac",
					Digest:     hmacDigest(hmacKey, vkToken),
				},
				AllowedModels:   []string{"*"},
				AllowedRoutes:   []string{"chat"},
				RateLimitPolicy: "ratelimit/strict",
			}},
		},
		{
			// Invalid: qpm=0 fails validation!
			Key: xds.RateLimitKey("strict"),
			Kind: &aigwv1.Resource_RateLimitPolicy{RateLimitPolicy: &aigwv1.RateLimitPolicy{
				Name:        "ratelimit/strict",
				Scope:       aigwv1.RateLimitPolicy_SCOPE_KEY,
				Qpm:         &zeroQPM,
				FailureMode: aigwv1.FailureMode_FAIL_CLOSED,
				Backend:     aigwv1.RateLimitPolicy_BACKEND_LOCAL,
			}},
		},
		{
			Key: xds.RouteKey("ai_routes", "default", "chat"),
			Kind: &aigwv1.Resource_Route{Route: &aigwv1.RouteResource{
				Name:            "chat",
				RouteConfigName: "ai_routes",
				VhostName:       "default",
				Domains:         []string{"*"},
				Match:           &aigwv1.RouteMatch{Prefix: "/v1/chat/completions"},
				Ai: &aigwv1.AiRouteConfig{
					ProviderPool:   "pool/openai",
					AllowStreaming: true,
				},
			}},
		},
	}, nil)

	diags := deltaSrv.WaitNACK(t, n1)
	if len(diags) != 1 || diags[0].Key != xds.RateLimitKey("strict") {
		t.Fatalf("expected isolated NACK for ratelimit/strict, got %+v", diags)
	}

	// Fail-Closed check: request with vkToken referencing missing ratelimit/strict MUST be rejected with 503!
	reqBody := `{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`
	code, respBody := postChat(t, "http://"+ingressAddr+"/v1/chat/completions", "Bearer "+vkToken, reqBody)
	if code != nethttp.StatusServiceUnavailable || !strings.Contains(respBody, "policy_unavailable") {
		t.Fatalf("expected 503 policy_unavailable (Fail-Closed), got %d %s", code, respBody)
	}

	// Kill stream and verify reconnect initial_resource_versions excludes rejected ratelimit/strict!
	deltaSrv.KillStream()
	deltaSrv.WaitStreamCount(t, 2)
	reconnVers := deltaSrv.InitialVersions(1)
	if _, hasBad := reconnVers[xds.RateLimitKey("strict")]; hasBad {
		t.Fatalf("rejected ratelimit/strict must not appear in reconnect initial_resource_versions")
	}
	if _, hasVK := reconnVers[xds.VirtualKeyKey(vkID)]; !hasVK {
		t.Fatalf("valid virtual key missing from reconnect initial_resource_versions: %+v", reconnVers)
	}

	// Push fixed RateLimitPolicy + rotated API key -> requests must immediately succeed with apiKey2!
	validQPM := uint64(60)
	n2 := deltaSrv.Push(t, []*aigwv1.Resource{
		{
			Key: xds.RateLimitKey("strict"),
			Kind: &aigwv1.Resource_RateLimitPolicy{RateLimitPolicy: &aigwv1.RateLimitPolicy{
				Name:        "ratelimit/strict",
				Scope:       aigwv1.RateLimitPolicy_SCOPE_KEY,
				Qpm:         &validQPM,
				FailureMode: aigwv1.FailureMode_FAIL_CLOSED,
				Backend:     aigwv1.RateLimitPolicy_BACKEND_LOCAL,
			}},
		},
		{
			Key: xds.SecretKey("sds/openai-key"),
			Kind: &aigwv1.Resource_Secret{Secret: &aigwv1.SecretResource{
				Name:          "sds/openai-key",
				Kind:          aigwv1.SecretResource_KIND_GENERIC,
				GenericSecret: []byte(apiKey2),
			}},
		},
	}, nil)
	deltaSrv.WaitACK(t, n2)

	code, respBody = postChat(t, "http://"+ingressAddr+"/v1/chat/completions", "Bearer "+vkToken, reqBody)
	if code != 200 {
		t.Fatalf("expected 200 after fixing RateLimitPolicy, got %d %s", code, respBody)
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(respBody), &parsed); err != nil || parsed["id"] != "cmpl-1" {
		t.Fatalf("unexpected response body: %s", respBody)
	}
	if got, _ := lastAuth.Load().(string); got != "Bearer "+apiKey2 {
		t.Fatalf("expected rotated upstream auth Bearer %s, got %q", apiKey2, got)
	}
}
