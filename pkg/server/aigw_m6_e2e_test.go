package server_test

import (
	"context"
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
	"golang.org/x/net/http2"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/config"
	"go-voy/pkg/controlplane/ledger"
	"go-voy/pkg/policy/redistest"
	"go-voy/pkg/server"
	"go-voy/pkg/xds"
	"go-voy/pkg/xds/ads/fake"
)

func genM6CertPEM(t *testing.T, cn string) (certPEM, keyPEM []byte, cert *x509.Certificate) {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	serial, _ := rand.Int(rand.Reader, big.NewInt(1<<60))
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              []string{cn, "localhost"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	cert, _ = x509.ParseCertificate(der)
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(priv)})
	return certPEM, keyPEM, cert
}

func tlsCertSecret(name string, certPEM, keyPEM []byte) *tlsv3.Secret {
	return &tlsv3.Secret{
		Name: name,
		Type: &tlsv3.Secret_TlsCertificate{
			TlsCertificate: &tlsv3.TlsCertificate{
				CertificateChain: &corev3.DataSource{
					Specifier: &corev3.DataSource_InlineBytes{InlineBytes: certPEM},
				},
				PrivateKey: &corev3.DataSource{
					Specifier: &corev3.DataSource_InlineBytes{InlineBytes: keyPEM},
				},
			},
		},
	}
}

func aiStyleCDSCluster(t *testing.T, name, ip string, port uint32, provider, baseURL, apiStyle, sni, caSecret string) *clusterv3.Cluster {
	t.Helper()
	st, err := structpb.NewStruct(map[string]any{
		"provider":           provider,
		"base_url":           baseURL,
		"api_style":          apiStyle,
		"supports_streaming": true,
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

func TestM6CrossProtocolAndFallbackE2E(t *testing.T) {
	const (
		hmacKey = "m6-hmac-secret"
		rawVK   = "vk_m6proto0001.secretval"
		keyID   = "vk_m6proto0001"
	)

	var (
		anthHits      atomic.Int32
		openaiHits    atomic.Int32
		failOpenAI429 atomic.Bool
	)

	// Anthropic mock upstream (/v1/messages, x-api-key + anthropic-version).
	anthCert, anthCAPEM := testCertForHost(t, "api.anthropic.m6.test")
	anthSrv := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		anthHits.Add(1)
		if r.URL.Path != "/v1/messages" {
			nethttp.Error(w, "wrong path: "+r.URL.Path, 400)
			return
		}
		if r.Header.Get("X-Api-Key") != "sk-anth-upstream" || r.Header.Get("Anthropic-Version") == "" {
			nethttp.Error(w, "missing anthropic auth headers", 401)
			return
		}
		if r.Header.Get("Authorization") != "" {
			nethttp.Error(w, "client Authorization leaked to anthropic", 400)
			return
		}
		body, _ := io.ReadAll(r.Body)
		var req map[string]any
		_ = json.Unmarshal(body, &req)
		if req["model"] != "claude-3-5-sonnet" {
			nethttp.Error(w, fmt.Sprintf("unexpected model %v", req["model"]), 400)
			return
		}
		if stream, _ := req["stream"].(bool); stream {
			w.Header().Set("Content-Type", "text/event-stream")
			fl := w.(nethttp.Flusher)
			_, _ = w.Write([]byte("event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_s1\",\"model\":\"claude-3-5-sonnet\",\"usage\":{\"input_tokens\":14}}}\n\n"))
			fl.Flush()
			_, _ = w.Write([]byte("event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n"))
			_, _ = w.Write([]byte("event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"from-claude\"}}\n\n"))
			fl.Flush()
			_, _ = w.Write([]byte("event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":6}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"))
			fl.Flush()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"id":"msg_u1",
			"type":"message",
			"role":"assistant",
			"model":"claude-3-5-sonnet",
			"content":[{"type":"text","text":"hello-from-anthropic"}],
			"stop_reason":"end_turn",
			"usage":{"input_tokens":12,"output_tokens":8}
		}`))
	}))
	anthSrv.TLS = &tls.Config{Certificates: []tls.Certificate{anthCert}}
	anthSrv.StartTLS()
	defer anthSrv.Close()
	anthHost, anthPort := hostPort(t, anthSrv.URL)

	// OpenAI mock upstream (/v1/chat/completions, Authorization: Bearer).
	oaiCert, oaiCAPEM := testCertForHost(t, "api.openai.m6.test")
	oaiSrv := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		openaiHits.Add(1)
		if failOpenAI429.Load() {
			w.WriteHeader(nethttp.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"message":"rate limited"}}`))
			return
		}
		if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer sk-oai-upstream" {
			nethttp.Error(w, "bad openai path/auth", 400)
			return
		}
		body, _ := io.ReadAll(r.Body)
		var req map[string]any
		_ = json.Unmarshal(body, &req)
		if stream, _ := req["stream"].(bool); stream {
			w.Header().Set("Content-Type", "text/event-stream")
			fl := w.(nethttp.Flusher)
			_, _ = w.Write([]byte("data: {\"id\":\"chatcmpl-1\",\"object\":\"chat.completion.chunk\",\"model\":\"gpt-4o\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"from-gpt\"},\"finish_reason\":null}]}\n\n"))
			fl.Flush()
			_, _ = w.Write([]byte("data: {\"id\":\"chatcmpl-1\",\"object\":\"chat.completion.chunk\",\"model\":\"gpt-4o\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":9,\"completion_tokens\":5,\"total_tokens\":14}}\n\ndata: [DONE]\n\n"))
			fl.Flush()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"id":"chatcmpl-u1",
			"object":"chat.completion",
			"model":"gpt-4o",
			"choices":[{"index":0,"message":{"role":"assistant","content":"hello-from-openai"},"finish_reason":"stop"}],
			"usage":{"prompt_tokens":9,"completion_tokens":4,"total_tokens":13}
		}`))
	}))
	oaiSrv.TLS = &tls.Config{Certificates: []tls.Certificate{oaiCert}}
	oaiSrv.StartTLS()
	defer oaiSrv.Close()
	oaiHost, oaiPort := hostPort(t, oaiSrv.URL)

	store := ledger.NewMemoryStore()
	usageAddr, billingAddr, capIng := startIngestServers(t, store)
	rs := redistest.New(t)
	ads := fake.New(t)
	ingressAddr := freeTCPAddr(t)
	adminAddr := freeTCPAddr(t)

	rawCfg := fmt.Sprintf(`
node:
  id: govoy-m6-proto
  cluster: aigw-m6
admin:
  address: %s
istio:
  ads:
    address: 127.0.0.1:1
    insecure: true
    initial_fetch_timeout: 5s
    required_types: [CDS, RDS, SDS, TEAM_MEMBER, VIRTUAL_KEY, PROVIDER_POOL, FALLBACK]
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

	ads.Push(xds.SecretType, "v1",
		caSecret("ca/anth", anthCAPEM),
		caSecret("ca/oai", oaiCAPEM),
		genericSecret("aigw/hmac", hmacKey),
		genericSecret("cred/anth", "sk-anth-upstream"),
		genericSecret("cred/oai", "sk-oai-upstream"),
	)
	ads.Push(xds.ClusterType, "v1",
		aiStyleCDSCluster(t, "anth_cluster", anthHost, anthPort, "anthropic", "https://api.anthropic.m6.test", "API_STYLE_ANTHROPIC_MESSAGES", "api.anthropic.m6.test", "ca/anth"),
		aiStyleCDSCluster(t, "oai_cluster", oaiHost, oaiPort, "openai", "https://api.openai.m6.test", "API_STYLE_OPENAI_CHAT_COMPLETIONS", "api.openai.m6.test", "ca/oai"),
	)
	ads.Push(xds.TeamMemberType, "v1", &aigwv1.TeamMemberConfig{
		Name:     "tm/team_m6/m1",
		TeamId:   "team_m6",
		MemberId: "m1",
		Role:     aigwv1.Role_ROLE_OWNER,
		Status:   aigwv1.Status_STATUS_ACTIVE,
	})
	ads.Push(xds.VirtualKeyType, "v1", &aigwv1.VirtualKeyConfig{
		Name:          "vk/" + keyID,
		KeyId:         keyID,
		TeamId:        "team_m6",
		MemberId:      "m1",
		Status:        aigwv1.Status_STATUS_ACTIVE,
		AllowedRoutes: []string{"to_anth", "to_oai", "fb_oai_anth"},
		AllowedModels: []string{"*"},
		Verifier: &aigwv1.VirtualKeyVerifier{
			Algorithm:  aigwv1.VirtualKeyVerifier_ALGORITHM_HMAC_SHA256,
			Version:    1,
			SecretName: "aigw/hmac",
			Digest:     hmacDigest([]byte(hmacKey), rawVK),
		},
	})
	ads.Push(xds.ProviderPoolType, "v1",
		&aigwv1.ProviderPool{
			Name:      "pool/anth",
			Selection: aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN,
			Targets: []*aigwv1.ProviderTarget{{
				Name:             "anth-1",
				Cluster:          "anth_cluster",
				CredentialSecret: "cred/anth",
				Weight:           1,
				Enabled:          true,
				Models:           []*aigwv1.ModelMapping{{RequestedModel: "gpt-4o", UpstreamModel: "claude-3-5-sonnet"}},
			}},
		},
		&aigwv1.ProviderPool{
			Name:      "pool/oai",
			Selection: aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN,
			Targets: []*aigwv1.ProviderTarget{{
				Name:             "oai-1",
				Cluster:          "oai_cluster",
				CredentialSecret: "cred/oai",
				Weight:           1,
				Enabled:          true,
				Models:           []*aigwv1.ModelMapping{{RequestedModel: "claude-3-5-sonnet", UpstreamModel: "gpt-4o"}, {RequestedModel: "gpt-4o", UpstreamModel: "gpt-4o"}},
			}},
		},
	)
	ads.Push(xds.FallbackPolicyType, "v1", &aigwv1.FallbackPolicy{
		Name:                    "fallback/oai_to_anth",
		TargetRefs:              []string{"pool/anth"},
		Triggers:                []aigwv1.FallbackTrigger{aigwv1.FallbackTrigger_TRIGGER_RATE_LIMITED},
		RetriableStatusCodes:    []uint32{429},
		MaxAttempts:             2,
		AllowRetryNonIdempotent: true,
	})

	routeFor := func(name, prefix, pool, fb string) *routev3.Route {
		aiAny, _ := anypb.New(&aigwv1.AiRouteConfig{
			ProviderPool:   pool,
			FallbackPolicy: fb,
			AllowStreaming: true,
		})
		return &routev3.Route{
			Name:  name,
			Match: &routev3.RouteMatch{PathSpecifier: &routev3.RouteMatch_Prefix{Prefix: prefix}},
			Action: &routev3.Route_Route{
				Route: &routev3.RouteAction{
					ClusterSpecifier: &routev3.RouteAction_Cluster{Cluster: "oai_cluster"},
				},
			},
			TypedPerFilterConfig: map[string]*anypb.Any{"go_voy.filters.http.aigw": aiAny},
		}
	}
	ads.Push(xds.RouteType, "v1", &routev3.RouteConfiguration{
		Name: "ai_routes",
		VirtualHosts: []*routev3.VirtualHost{{
			Name:    "ai",
			Domains: []string{"*"},
			Routes: []*routev3.Route{
				routeFor("to_anth", "/v1/chat/completions", "pool/anth", ""),
				routeFor("to_oai", "/v1/messages", "pool/oai", ""),
				routeFor("fb_oai_anth", "/v1/fb/chat/completions", "pool/oai", "fallback/oai_to_anth"),
			},
		}},
	})
	waitUntil(t, 4*time.Second, "ready", func() bool {
		c, _ := httpGet(t, "http://"+adminAddr+"/ready")
		return c == 200
	})

	// 1) OpenAI Chat non-streaming -> Anthropic upstream -> OpenAI Chat response.
	code, respBody := postChat(t, "http://"+ingressAddr+"/v1/chat/completions", "Bearer "+rawVK,
		`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`)
	if code != 200 || !strings.Contains(respBody, "hello-from-anthropic") || !strings.Contains(respBody, `"choices"`) {
		t.Fatalf("Chat -> Anthropic non-stream failed: code=%d body=%s", code, respBody)
	}

	// 2) OpenAI Chat SSE -> Anthropic upstream -> OpenAI Chat SSE ending with [DONE].
	codeS, sseBody := postChat(t, "http://"+ingressAddr+"/v1/chat/completions", "Bearer "+rawVK,
		`{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"stream"}]}`)
	if codeS != 200 || !strings.Contains(sseBody, "from-claude") || !strings.Contains(sseBody, "[DONE]") {
		t.Fatalf("Chat -> Anthropic SSE failed: code=%d body=%q", codeS, sseBody)
	}

	// 3) Anthropic Messages (x-api-key auth) -> OpenAI Chat upstream -> Anthropic Messages JSON.
	req, _ := nethttp.NewRequest(nethttp.MethodPost, "http://"+ingressAddr+"/v1/messages",
		strings.NewReader(`{"model":"claude-3-5-sonnet","max_tokens":64,"messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Api-Key", rawVK)
	resp, err := (&nethttp.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("Anthropic -> OpenAI request: %v", err)
	}
	b3, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(b3), "hello-from-openai") || !strings.Contains(string(b3), `"type":"message"`) {
		t.Fatalf("Anthropic -> OpenAI failed: code=%d body=%s", resp.StatusCode, b3)
	}

	// 4) Cross-protocol pre-first-byte fallback: OpenAI 429 -> Anthropic 200.
	failOpenAI429.Store(true)
	codeFB, bodyFB := postChat(t, "http://"+ingressAddr+"/v1/fb/chat/completions", "Bearer "+rawVK,
		`{"model":"gpt-4o","messages":[{"role":"user","content":"fallback"}]}`)
	if codeFB != 200 || !strings.Contains(bodyFB, "hello-from-anthropic") {
		t.Fatalf("Cross-protocol fallback failed: code=%d body=%s", codeFB, bodyFB)
	}

	waitUntil(t, 3*time.Second, "4 usage reports", func() bool {
		return len(capIng.snapshotReports()) >= 4
	})
}

func TestM6DownstreamTLSH2SDSRotationAndCancel(t *testing.T) {
	const (
		hmacKey = "m6-hmac-h2"
		rawVK   = "vk_m6h20000001.secretval"
		keyID   = "vk_m6h20000001"
	)

	var canceledByClient atomic.Int32
	upCert, upCAPEM := testCertForHost(t, "api.h2up.m6.test")
	upSrv := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), "cancel-me") {
			w.Header().Set("Content-Type", "text/event-stream")
			fl := w.(nethttp.Flusher)
			_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"tok1\"}}]}\n\n"))
			fl.Flush()
			select {
			case <-r.Context().Done():
				canceledByClient.Add(1)
			case <-time.After(3 * time.Second):
			}
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(nethttp.Flusher)
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":3,\"total_tokens\":8}}\n\ndata: [DONE]\n\n"))
		fl.Flush()
	}))
	upSrv.TLS = &tls.Config{Certificates: []tls.Certificate{upCert}}
	upSrv.StartTLS()
	defer upSrv.Close()
	upHost, upPort := hostPort(t, upSrv.URL)

	cert1PEM, key1PEM, c1 := genM6CertPEM(t, "ingress-v1.m6.test")
	cert2PEM, key2PEM, c2 := genM6CertPEM(t, "ingress-v2.m6.test")

	store := ledger.NewMemoryStore()
	usageAddr, billingAddr, _ := startIngestServers(t, store)
	rs := redistest.New(t)
	ads := fake.New(t)
	ingressAddr := freeTCPAddr(t)
	adminAddr := freeTCPAddr(t)

	rawCfg := fmt.Sprintf(`
node:
  id: govoy-m6-h2
  cluster: aigw-m6
admin:
  address: %s
istio:
  ads:
    address: 127.0.0.1:1
    insecure: true
    initial_fetch_timeout: 5s
    required_types: [CDS, RDS, SDS, TEAM_MEMBER, VIRTUAL_KEY, PROVIDER_POOL]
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
    - name: ai_ingress_tls
      address: %s
      tls:
        enabled: true
        server_certificate_secret: sds/ingress-cert
        alpn_protocols: ["h2", "http/1.1"]
      filter_chains:
        - name: default
          filters:
            - name: envoy.filters.network.http_connection_manager
              typed_config:
                stat_prefix: ai_ingress_tls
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

	// Before sds/ingress-cert arrives, /ready must stay 503 warming.
	if c, _ := httpGet(t, "http://"+adminAddr+"/ready"); c != 503 {
		t.Fatalf("expected 503 warming before ingress cert, got %d", c)
	}

	ads.Push(xds.SecretType, "v1",
		tlsCertSecret("sds/ingress-cert", cert1PEM, key1PEM),
		caSecret("ca/up", upCAPEM),
		genericSecret("aigw/hmac", hmacKey),
		genericSecret("cred/up", "sk-up"),
	)
	ads.Push(xds.ClusterType, "v1",
		aiStyleCDSCluster(t, "up_cluster", upHost, upPort, "openai", "https://api.h2up.m6.test", "API_STYLE_OPENAI_CHAT_COMPLETIONS", "api.h2up.m6.test", "ca/up"),
	)
	ads.Push(xds.TeamMemberType, "v1", &aigwv1.TeamMemberConfig{
		Name: "tm/team_h2/m1", TeamId: "team_h2", MemberId: "m1",
		Role: aigwv1.Role_ROLE_OWNER, Status: aigwv1.Status_STATUS_ACTIVE,
	})
	ads.Push(xds.VirtualKeyType, "v1", &aigwv1.VirtualKeyConfig{
		Name: "vk/" + keyID, KeyId: keyID, TeamId: "team_h2", MemberId: "m1",
		Status: aigwv1.Status_STATUS_ACTIVE, AllowedRoutes: []string{"chat"}, AllowedModels: []string{"*"},
		Verifier: &aigwv1.VirtualKeyVerifier{
			Algorithm: aigwv1.VirtualKeyVerifier_ALGORITHM_HMAC_SHA256, Version: 1,
			SecretName: "aigw/hmac", Digest: hmacDigest([]byte(hmacKey), rawVK),
		},
	})
	ads.Push(xds.ProviderPoolType, "v1", &aigwv1.ProviderPool{
		Name: "pool/up", Selection: aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN,
		Targets: []*aigwv1.ProviderTarget{{Name: "up-1", Cluster: "up_cluster", CredentialSecret: "cred/up", Weight: 1, Enabled: true}},
	})
	aiAny, _ := anypb.New(&aigwv1.AiRouteConfig{ProviderPool: "pool/up", AllowStreaming: true})
	ads.Push(xds.RouteType, "v1", &routev3.RouteConfiguration{
		Name: "ai_routes",
		VirtualHosts: []*routev3.VirtualHost{{
			Name: "ai", Domains: []string{"*"},
			Routes: []*routev3.Route{{
				Name:                 "chat",
				Match:                &routev3.RouteMatch{PathSpecifier: &routev3.RouteMatch_Prefix{Prefix: "/v1/"}},
				Action:               &routev3.Route_Route{Route: &routev3.RouteAction{ClusterSpecifier: &routev3.RouteAction_Cluster{Cluster: "up_cluster"}}},
				TypedPerFilterConfig: map[string]*anypb.Any{"go_voy.filters.http.aigw": aiAny},
			}},
		}},
	})

	waitUntil(t, 4*time.Second, "tls h2 server ready", func() bool {
		c, _ := httpGet(t, "http://"+adminAddr+"/ready")
		return c == 200
	})

	rootPool1 := x509.NewCertPool()
	rootPool1.AddCert(c1)
	tr1 := &http2.Transport{TLSClientConfig: &tls.Config{RootCAs: rootPool1, ServerName: "ingress-v1.m6.test"}}
	defer tr1.CloseIdleConnections()
	h2Client1 := &nethttp.Client{Transport: tr1}

	// Concurrent H2 SSE streams with RST_STREAM cancellation on stream 1.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ctx, cancel := context.WithCancel(context.Background())
		req, _ := nethttp.NewRequestWithContext(ctx, nethttp.MethodPost, "https://"+ingressAddr+"/v1/chat/completions",
			strings.NewReader(`{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"cancel-me"}]}`))
		req.Header.Set("Authorization", "Bearer "+rawVK)
		req.Header.Set("Content-Type", "application/json")
		resp, err := h2Client1.Do(req)
		if err != nil {
			cancel()
			t.Errorf("cancel stream failed: %v", err)
			return
		}
		if resp.TLS == nil || resp.TLS.NegotiatedProtocol != "h2" {
			t.Errorf("expected ALPN h2, got %v", resp.TLS)
		}
		buf := make([]byte, 128)
		_, _ = resp.Body.Read(buf)
		cancel()
		_ = resp.Body.Close()
	}()

	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, _ := nethttp.NewRequest(nethttp.MethodPost, "https://"+ingressAddr+"/v1/chat/completions",
				strings.NewReader(`{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"hello"}]}`))
			req.Header.Set("Authorization", "Bearer "+rawVK)
			req.Header.Set("Content-Type", "application/json")
			resp, err := h2Client1.Do(req)
			if err != nil {
				t.Errorf("sibling h2 stream: %v", err)
				return
			}
			b, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != 200 || !strings.Contains(string(b), "[DONE]") {
				t.Errorf("unexpected sibling h2 response: status=%d body=%q", resp.StatusCode, b)
			}
		}()
	}
	wg.Wait()

	waitUntil(t, 2*time.Second, "upstream cancellation from RST_STREAM", func() bool {
		return canceledByClient.Load() >= 1
	})

	// Push rotated ingress cert v2 over ADS and confirm new handshake gets cert v2.
	ads.Push(xds.SecretType, "v2",
		tlsCertSecret("sds/ingress-cert", cert2PEM, key2PEM),
		caSecret("ca/up", upCAPEM),
		genericSecret("aigw/hmac", hmacKey),
		genericSecret("cred/up", "sk-up"),
	)

	rootPool2 := x509.NewCertPool()
	rootPool2.AddCert(c2)
	tr2 := &http2.Transport{TLSClientConfig: &tls.Config{RootCAs: rootPool2, ServerName: "ingress-v2.m6.test"}}
	defer tr2.CloseIdleConnections()
	h2Client2 := &nethttp.Client{Transport: tr2}

	waitUntil(t, 4*time.Second, "rotated ingress cert v2", func() bool {
		req, _ := nethttp.NewRequest(nethttp.MethodPost, "https://"+ingressAddr+"/v1/chat/completions",
			strings.NewReader(`{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"rotated"}]}`))
		req.Header.Set("Authorization", "Bearer "+rawVK)
		req.Header.Set("Content-Type", "application/json")
		resp, err := h2Client2.Do(req)
		if err != nil {
			return false
		}
		_, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode == 200 && len(resp.TLS.PeerCertificates) > 0 && resp.TLS.PeerCertificates[0].Subject.CommonName == "ingress-v2.m6.test"
	})
}
