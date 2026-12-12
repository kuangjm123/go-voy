package server_test

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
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
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/config"
	"go-voy/pkg/server"
	"go-voy/pkg/xds"
	"go-voy/pkg/xds/ads/fake"
)

func testCertForHost(t *testing.T, dnsName string) (tls.Certificate, []byte) {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: dnsName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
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
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(priv)})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return cert, certPEM
}

func aiCDSCluster(t *testing.T, name, ip string, port uint32, provider, baseURL, sni, caSecret string) *clusterv3.Cluster {
	t.Helper()
	st, err := structpb.NewStruct(map[string]any{
		"provider":           provider,
		"base_url":           baseURL,
		"api_style":          "API_STYLE_OPENAI_CHAT_COMPLETIONS",
		"supports_streaming": false,
	})
	if err != nil {
		t.Fatal(err)
	}
	utcAny, err := anypb.New(&tlsv3.UpstreamTlsContext{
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
			ConfigType: &corev3.TransportSocket_TypedConfig{TypedConfig: utcAny},
		},
		Metadata: &corev3.Metadata{
			FilterMetadata: map[string]*structpb.Struct{"go_voy.aigw": st},
		},
	}
}

func genericSecret(name, val string) *tlsv3.Secret {
	return &tlsv3.Secret{
		Name: name,
		Type: &tlsv3.Secret_GenericSecret{
			GenericSecret: &tlsv3.GenericSecret{
				Secret: &corev3.DataSource{
					Specifier: &corev3.DataSource_InlineBytes{InlineBytes: []byte(val)},
				},
			},
		},
	}
}

func caSecret(name string, pemBytes []byte) *tlsv3.Secret {
	return &tlsv3.Secret{
		Name: name,
		Type: &tlsv3.Secret_ValidationContext{
			ValidationContext: &tlsv3.CertificateValidationContext{
				TrustedCa: &corev3.DataSource{
					Specifier: &corev3.DataSource_InlineBytes{InlineBytes: pemBytes},
				},
			},
		},
	}
}

func postChat(t *testing.T, url, auth, body string) (int, string) {
	t.Helper()
	req, err := nethttp.NewRequest(nethttp.MethodPost, url, bytes.NewBufferString(body))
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
		t.Fatalf("POST %s: %v", url, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// TestM2EndToEndHTTPSRotationAndFallback verifies all M2 acceptance criteria:
//   - real provider keys come only from SDS and are redacted in admin endpoints;
//   - secret rotation takes effect without restarting govoy;
//   - 429/503 trigger credential failover -> cross-provider HTTPS fallback;
//   - all-429 exhaustion preserves 429 status/body instead of returning 502;
//   - stream:true is explicitly rejected with 400.
func TestM2EndToEndHTTPSRotationAndFallback(t *testing.T) {
	const (
		clientFakeAuth = "Bearer vk_client_should_not_leak"
		keyOpenAI1     = "sk-openai-key-one"
		keyOpenAI2     = "sk-openai-key-two"
		keyBackup1     = "sk-backup-key-one"
		keyBackup2     = "sk-backup-key-rotated"
	)

	openaiCert, openaiCA := testCertForHost(t, "api.openai.test")
	backupCert, backupCA := testCertForHost(t, "api.backup.test")

	var mu sync.Mutex
	var openaiAuths, backupAuths []string
	var forceAll429 atomic.Bool

	openaiSrv := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		auth := r.Header.Get("Authorization")
		mu.Lock()
		openaiAuths = append(openaiAuths, auth)
		mu.Unlock()
		if forceAll429.Load() {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(nethttp.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":"rate_limited_all"}`))
			return
		}
		if auth == "Bearer "+keyOpenAI1 {
			w.WriteHeader(nethttp.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":"rate_limited_key1"}`))
			return
		}
		w.WriteHeader(nethttp.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"openai_overloaded"}`))
	}))
	openaiSrv.TLS = &tls.Config{Certificates: []tls.Certificate{openaiCert}}
	openaiSrv.StartTLS()
	defer openaiSrv.Close()

	backupSrv := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		auth := r.Header.Get("Authorization")
		mu.Lock()
		backupAuths = append(backupAuths, auth)
		mu.Unlock()
		if forceAll429.Load() {
			w.WriteHeader(nethttp.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":"backup_also_429"}`))
			return
		}
		b, _ := io.ReadAll(r.Body)
		var reqObj map[string]any
		_ = json.Unmarshal(b, &reqObj)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"id":"chat-1","model":%q,"auth_ok":true}`, reqObj["model"])
	}))
	backupSrv.TLS = &tls.Config{Certificates: []tls.Certificate{backupCert}}
	backupSrv.StartTLS()
	defer backupSrv.Close()

	h1, p1 := hostPort(t, openaiSrv.URL)
	h2, p2 := hostPort(t, backupSrv.URL)

	fakeADS := fake.New(t)
	ingressAddr := freeTCPAddr(t)
	adminAddr := freeTCPAddr(t)
	rawCfg := fmt.Sprintf(`
node:
  id: govoy-m2-test
  cluster: aigw-m2
admin:
  address: %s
istio:
  ads:
    address: 127.0.0.1:1
    insecure: true
    initial_fetch_timeout: 5s
    backoff_base: 20ms
    backoff_max: 80ms
    required_types: [CDS, RDS, SDS, PROVIDER_POOL, FALLBACK]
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
`, adminAddr, ingressAddr)
	cfg, err := config.Parse([]byte(rawCfg))
	if err != nil {
		t.Fatalf("config.Parse: %v", err)
	}

	srv, err := server.New(cfg, server.WithADSDialOptions(grpc.WithContextDialer(fakeADS.Dialer())))
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("server.Start: %v", err)
	}
	defer func() {
		_ = srv.Shutdown(t.Context())
	}()

	fakeADS.WaitRequestCount(t, 5)

	// Push CDS, ProviderPools, FallbackPolicy, RDS, then SDS secrets.
	fakeADS.Push(xds.ClusterType, "v1",
		aiCDSCluster(t, "c_openai", h1, p1, "openai", "https://api.openai.test", "api.openai.test", "ca/openai"),
		aiCDSCluster(t, "c_backup", h2, p2, "vllm", "https://api.backup.test", "api.backup.test", "ca/backup"),
	)
	fakeADS.WaitACK(t, xds.ClusterType, "v1")

	poolPrimary := &aigwv1.ProviderPool{
		Name:      "pool/openai",
		Selection: aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN,
		Targets: []*aigwv1.ProviderTarget{
			{Name: "k1", Cluster: "c_openai", CredentialSecret: "cred/openai-1", Weight: 1, Enabled: true},
			{Name: "k2", Cluster: "c_openai", CredentialSecret: "cred/openai-2", Weight: 1, Enabled: true},
		},
		Cooldown: &aigwv1.Cooldown{
			Duration:    durationpb.New(50 * time.Millisecond),
			StatusCodes: []uint32{429},
			Scope:       aigwv1.CooldownScope_COOLDOWN_PROVIDER_CREDENTIAL,
		},
	}
	poolBackup := &aigwv1.ProviderPool{
		Name:      "pool/backup",
		Selection: aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN,
		Targets: []*aigwv1.ProviderTarget{
			{
				Name:             "b1",
				Cluster:          "c_backup",
				CredentialSecret: "cred/backup-1",
				Weight:           1,
				Enabled:          true,
				Models:           []*aigwv1.ModelMapping{{RequestedModel: "gpt-4o", UpstreamModel: "qwen-72b"}},
			},
		},
	}
	fakeADS.Push(xds.ProviderPoolType, "v1", poolPrimary, poolBackup)
	fakeADS.WaitACK(t, xds.ProviderPoolType, "v1")

	fb := &aigwv1.FallbackPolicy{
		Name:                    "fallback/ai",
		Triggers:                []aigwv1.FallbackTrigger{aigwv1.FallbackTrigger_TRIGGER_RATE_LIMITED, aigwv1.FallbackTrigger_TRIGGER_SERVER_ERROR},
		TargetRefs:              []string{"pool/backup"},
		MaxAttempts:             3,
		TotalTimeout:            durationpb.New(5 * time.Second),
		PerTryTimeout:           durationpb.New(2 * time.Second),
		AllowRetryNonIdempotent: true,
		RetriableStatusCodes:    []uint32{500, 502, 503, 504},
	}
	fakeADS.Push(xds.FallbackPolicyType, "v1", fb)
	fakeADS.WaitACK(t, xds.FallbackPolicyType, "v1")

	aiAny, err := anypb.New(&aigwv1.AiRouteConfig{
		ProviderPool:   "pool/openai",
		FallbackPolicy: "fallback/ai",
		AllowStreaming: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	rc := &routev3.RouteConfiguration{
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
	}
	fakeADS.Push(xds.RouteType, "v1", rc)
	fakeADS.WaitACK(t, xds.RouteType, "v1")

	fakeADS.Push(xds.SecretType, "v1",
		caSecret("ca/openai", openaiCA),
		caSecret("ca/backup", backupCA),
		genericSecret("cred/openai-1", keyOpenAI1),
		genericSecret("cred/openai-2", keyOpenAI2),
		genericSecret("cred/backup-1", keyBackup1),
	)
	fakeADS.WaitACK(t, xds.SecretType, "v1")

	waitUntil(t, 3*time.Second, "/ready=200", func() bool {
		code, _ := httpGet(t, "http://"+adminAddr+"/ready")
		return code == 200
	})

	// 1. Primary k1 returns 429 -> k2 returns 503 -> fallback b1 (HTTPS) returns 200 with model rewritten to qwen-72b.
	code, body := postChat(t, "http://"+ingressAddr+"/v1/chat/completions", clientFakeAuth, `{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`)
	if code != 200 || !strings.Contains(body, `"qwen-72b"`) {
		t.Fatalf("fallback response = %d %s", code, body)
	}
	mu.Lock()
	if len(openaiAuths) != 2 || openaiAuths[0] != "Bearer "+keyOpenAI1 || openaiAuths[1] != "Bearer "+keyOpenAI2 {
		t.Fatalf("unexpected openai auths: %v", openaiAuths)
	}
	if len(backupAuths) != 1 || backupAuths[0] != "Bearer "+keyBackup1 {
		t.Fatalf("unexpected backup auths: %v", backupAuths)
	}
	for _, a := range append(append([]string(nil), openaiAuths...), backupAuths...) {
		if a == clientFakeAuth {
			t.Fatalf("client VirtualKey leaked to upstream!")
		}
	}
	mu.Unlock()

	// 2. Admin /config_dump and /xds must not contain any real provider keys.
	_, dumpBody := httpGet(t, "http://"+adminAddr+"/config_dump")
	_, xdsBody := httpGet(t, "http://"+adminAddr+"/xds")
	for _, secretVal := range []string{keyOpenAI1, keyOpenAI2, keyBackup1} {
		if strings.Contains(dumpBody, secretVal) || strings.Contains(xdsBody, secretVal) {
			t.Fatalf("admin output leaked provider secret %q", secretVal)
		}
	}

	// 3. Rotate cred/backup-1 via SDS without restarting govoy.
	fakeADS.Push(xds.SecretType, "v2",
		caSecret("ca/openai", openaiCA),
		caSecret("ca/backup", backupCA),
		genericSecret("cred/openai-1", keyOpenAI1),
		genericSecret("cred/openai-2", keyOpenAI2),
		genericSecret("cred/backup-1", keyBackup2),
	)
	fakeADS.WaitACK(t, xds.SecretType, "v2")

	// Wait past 50ms cooldown so next request runs cleanly.
	time.Sleep(70 * time.Millisecond)
	code, _ = postChat(t, "http://"+ingressAddr+"/v1/chat/completions", clientFakeAuth, `{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`)
	if code != 200 {
		t.Fatalf("post-rotation request failed: %d", code)
	}
	mu.Lock()
	lastBackupAuth := backupAuths[len(backupAuths)-1]
	mu.Unlock()
	if lastBackupAuth != "Bearer "+keyBackup2 {
		t.Fatalf("expected rotated key %q, got %q", keyBackup2, lastBackupAuth)
	}

	// 4. stream:true must be explicitly rejected with 400.
	code, body = postChat(t, "http://"+ingressAddr+"/v1/chat/completions", clientFakeAuth, `{"model":"gpt-4o","stream":true,"messages":[]}`)
	if code != 400 || !strings.Contains(body, "streaming_not_supported") {
		t.Fatalf("stream:true response = %d %s, want 400 streaming_not_supported", code, body)
	}

	// 5. All candidates returning 429 must preserve 429 (not 502).
	forceAll429.Store(true)
	code, body = postChat(t, "http://"+ingressAddr+"/v1/chat/completions", clientFakeAuth, `{"model":"gpt-4o","messages":[]}`)
	if code != 429 || !strings.Contains(body, "backup_also_429") {
		t.Fatalf("all-429 response = %d %s, want 429 backup_also_429", code, body)
	}
}
