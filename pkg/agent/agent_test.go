package agent

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	discoveryv3 "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	aigwv1 "go-voy/api/aigw/v1"
	cav1 "go-voy/api/ca/v1"
	"go-voy/pkg/config"
)

type testCA struct {
	rootCert *x509.Certificate
	rootPEM  []byte
	rootKey  *ecdsa.PrivateKey
}

func newTestCA(t *testing.T) *testCA {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	rootPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	return &testCA{rootCert: cert, rootPEM: rootPEM, rootKey: priv}
}

func (c *testCA) serverCreds(t *testing.T, requireClient bool) credentials.TransportCredentials {
	t.Helper()
	priv, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	now := time.Now().UTC()
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    now.Add(-time.Minute),
		NotAfter:     now.Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, _ := x509.CreateCertificate(rand.Reader, tmpl, c.rootCert, &priv.PublicKey, c.rootKey)
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, _ := x509.MarshalECPrivateKey(priv)
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	tlsCert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(c.rootPEM)
	cfg := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{tlsCert},
		ClientCAs:    pool,
	}
	if requireClient {
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return credentials.NewTLS(cfg)
}

type mockCAServer struct {
	cav1.UnimplementedCertificateAuthorityServer
	ca *testCA
}

func (m *mockCAServer) CreateCertificate(ctx context.Context, req *cav1.CreateCertificateRequest) (*cav1.CreateCertificateResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	vals := md.Get("authorization")
	if len(vals) == 0 || vals[0] != "Bearer test-token" {
		return nil, status.Error(codes.PermissionDenied, "bad token")
	}
	blk, _ := pem.Decode([]byte(req.GetCsrPem()))
	csr, err := x509.ParseCertificateRequest(blk.Bytes)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(10),
		Subject:      csr.Subject,
		NotBefore:    now.Add(-time.Minute),
		NotAfter:     now.Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		URIs:         csr.URIs,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, m.ca.rootCert, csr.PublicKey, m.ca.rootKey)
	if err != nil {
		return nil, err
	}
	leafPEM := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	return &cav1.CreateCertificateResponse{CertChainPem: []string{leafPEM, string(m.ca.rootPEM)}}, nil
}

type mockADSServer struct {
	discoveryv3.UnimplementedAggregatedDiscoveryServiceServer
}

func (m *mockADSServer) DeltaAggregatedResources(stream discoveryv3.AggregatedDiscoveryService_DeltaAggregatedResourcesServer) error {
	req, err := stream.Recv()
	if err != nil {
		return err
	}
	return stream.Send(&discoveryv3.DeltaDiscoveryResponse{
		SystemVersionInfo: "v1-" + req.GetNode().GetId(),
		TypeUrl:           req.GetTypeUrl(),
		Nonce:             "n-1",
	})
}

func TestCertProviderAndXDSProxyEndToEnd(t *testing.T) {
	ca := newTestCA(t)
	rootFile := filepath.Join(t.TempDir(), "root-cert.pem")
	if err := os.WriteFile(rootFile, ca.rootPEM, 0o644); err != nil {
		t.Fatal(err)
	}
	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte("test-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	caLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	caSrv := grpc.NewServer(grpc.Creds(ca.serverCreds(t, false)))
	cav1.RegisterCertificateAuthorityServer(caSrv, &mockCAServer{ca: ca})
	go func() { _ = caSrv.Serve(caLn) }()
	defer caSrv.Stop()

	adsLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	adsSrv := grpc.NewServer(grpc.Creds(ca.serverCreds(t, true)))
	discoveryv3.RegisterAggregatedDiscoveryServiceServer(adsSrv, &mockADSServer{})
	go func() { _ = adsSrv.Serve(adsLn) }()
	defer adsSrv.Stop()

	cp, err := NewCertProvider(CertOptions{
		CAAddress:  caLn.Addr().String(),
		RootCAFile: rootFile,
		TokenFile:  tokFile,
		SPIFFEID:   "spiffe://cluster.local/ns/aigw-system/sa/aigw-gateway",
	})
	if err != nil {
		t.Fatalf("NewCertProvider: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := cp.EnsureInitial(ctx); err != nil {
		t.Fatalf("EnsureInitial: %v", err)
	}
	if !cp.Ready() {
		t.Fatal("expected CertProvider to be ready")
	}

	proxy := NewXDSProxy("127.0.0.1:0", adsLn.Addr().String(), "localhost", cp)
	proxyAddr, err := proxy.Start()
	if err != nil {
		t.Fatalf("XDSProxy.Start: %v", err)
	}
	defer proxy.Stop()

	// Connect as govoy (plaintext to local XDSProxy) -> XDSProxy upgrades to mTLS upstream.
	conn, err := grpc.NewClient(proxyAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	stream, err := discoveryv3.NewAggregatedDiscoveryServiceClient(conn).DeltaAggregatedResources(ctx)
	if err != nil {
		t.Fatalf("DeltaAggregatedResources: %v", err)
	}
	if err := stream.Send(&discoveryv3.DeltaDiscoveryRequest{
		TypeUrl: "type.googleapis.com/govoy.aigw.v1.Resource",
	}); err != nil {
		t.Fatal(err)
	}
	resp, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv: %v", err)
	}
	if !strings.HasPrefix(resp.GetSystemVersionInfo(), "v1-") {
		t.Fatalf("unexpected system_version_info: %q", resp.GetSystemVersionInfo())
	}
}

func TestRenderBootstrapAndReadinessDrain(t *testing.T) {
	raw, err := RenderBootstrap(BootstrapOptions{
		NodeID:          "pod-1",
		NodeCluster:     "prod",
		XDSProxyAddress: "127.0.0.1:18090",
		RedisAddress:    "redis:6379",
	})
	if err != nil {
		t.Fatalf("RenderBootstrap: %v", err)
	}
	cfg, err := config.Parse(raw)
	if err != nil {
		t.Fatalf("Parse rendered bootstrap: %v", err)
	}
	if cfg.Node.ID != "pod-1" || cfg.Istio.ADS.Address != "127.0.0.1:18090" || !cfg.Istio.ADS.Insecure {
		t.Fatalf("unexpected rendered bootstrap: node=%+v ads=%+v", cfg.Node, cfg.Istio.ADS)
	}

	readySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ready" {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.NotFound(w, r)
	}))
	defer readySrv.Close()

	ag := &Agent{
		opts:       Options{GovoyAdminAddress: strings.TrimPrefix(readySrv.URL, "http://")},
		certs:      &CertProvider{},
		httpClient: readySrv.Client(),
	}
	// Inject a dummy non-expired cert to mark certs Ready.
	ca := newTestCA(t)
	ag.certs.cert.Store(&tls.Certificate{Leaf: ca.rootCert})

	if !ag.isReady() {
		t.Fatal("expected agent to be ready")
	}
	ag.draining.Store(true)
	if ag.isReady() {
		t.Fatal("expected agent to report not ready while draining")
	}
}

type mockIngestServer struct {
	aigwv1.UnimplementedUsageIngestServer
	aigwv1.UnimplementedBillingIngestServer
	lastPeerSPIFFE string
}

func (m *mockIngestServer) capturePeer(ctx context.Context) error {
	p, ok := peer.FromContext(ctx)
	if !ok || p.AuthInfo == nil {
		return status.Error(codes.PermissionDenied, "missing peer auth")
	}
	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(tlsInfo.State.VerifiedChains) == 0 || len(tlsInfo.State.VerifiedChains[0]) == 0 {
		return status.Error(codes.PermissionDenied, "missing verified client cert")
	}
	leaf := tlsInfo.State.VerifiedChains[0][0]
	if len(leaf.URIs) > 0 {
		m.lastPeerSPIFFE = leaf.URIs[0].String()
	}
	return nil
}

func (m *mockIngestServer) Report(ctx context.Context, batch *aigwv1.UsageBatch) (*aigwv1.Ack, error) {
	if err := m.capturePeer(ctx); err != nil {
		return nil, err
	}
	return &aigwv1.Ack{Accepted: uint32(len(batch.GetReports()))}, nil
}

func (m *mockIngestServer) Publish(ctx context.Context, batch *aigwv1.BillingBatch) (*aigwv1.Ack, error) {
	if err := m.capturePeer(ctx); err != nil {
		return nil, err
	}
	return &aigwv1.Ack{Accepted: uint32(len(batch.GetEvents()))}, nil
}

func TestGRPCProxyUsageAndBillingEndToEnd(t *testing.T) {
	ca := newTestCA(t)
	rootFile := filepath.Join(t.TempDir(), "root-cert.pem")
	if err := os.WriteFile(rootFile, ca.rootPEM, 0o644); err != nil {
		t.Fatal(err)
	}
	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte("test-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	caLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	caSrv := grpc.NewServer(grpc.Creds(ca.serverCreds(t, false)))
	cav1.RegisterCertificateAuthorityServer(caSrv, &mockCAServer{ca: ca})
	go func() { _ = caSrv.Serve(caLn) }()
	defer caSrv.Stop()

	ing := &mockIngestServer{}
	usageLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	usageSrv := grpc.NewServer(grpc.Creds(ca.serverCreds(t, true)))
	aigwv1.RegisterUsageIngestServer(usageSrv, ing)
	go func() { _ = usageSrv.Serve(usageLn) }()
	defer usageSrv.Stop()

	billingLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	billingSrv := grpc.NewServer(grpc.Creds(ca.serverCreds(t, true)))
	aigwv1.RegisterBillingIngestServer(billingSrv, ing)
	go func() { _ = billingSrv.Serve(billingLn) }()
	defer billingSrv.Stop()

	wantSPIFFE := "spiffe://cluster.local/ns/aigw-system/sa/aigw-gateway"
	cp, err := NewCertProvider(CertOptions{
		CAAddress:  caLn.Addr().String(),
		RootCAFile: rootFile,
		TokenFile:  tokFile,
		SPIFFEID:   wantSPIFFE,
	})
	if err != nil {
		t.Fatalf("NewCertProvider: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := cp.EnsureInitial(ctx); err != nil {
		t.Fatalf("EnsureInitial: %v", err)
	}

	usageProxy := NewGRPCProxy("usage", "127.0.0.1:0", usageLn.Addr().String(), "localhost", cp)
	usageProxyAddr, err := usageProxy.Start()
	if err != nil {
		t.Fatalf("usageProxy.Start: %v", err)
	}
	defer usageProxy.Stop()

	billingProxy := NewGRPCProxy("billing", "127.0.0.1:0", billingLn.Addr().String(), "localhost", cp)
	billingProxyAddr, err := billingProxy.Start()
	if err != nil {
		t.Fatalf("billingProxy.Start: %v", err)
	}
	defer billingProxy.Stop()

	uConn, err := grpc.NewClient(usageProxyAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer uConn.Close()
	uAck, err := aigwv1.NewUsageIngestClient(uConn).Report(ctx, &aigwv1.UsageBatch{
		Reports: []*aigwv1.UsageReport{{EventId: "u-1", RequestUuid: "req-1"}},
	})
	if err != nil {
		t.Fatalf("UsageIngest.Report via proxy: %v", err)
	}
	if uAck.GetAccepted() != 1 || ing.lastPeerSPIFFE != wantSPIFFE {
		t.Fatalf("unexpected usage ack=%+v peerSPIFFE=%q", uAck, ing.lastPeerSPIFFE)
	}

	bConn, err := grpc.NewClient(billingProxyAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer bConn.Close()
	bAck, err := aigwv1.NewBillingIngestClient(bConn).Publish(ctx, &aigwv1.BillingBatch{
		Events: []*aigwv1.BillingEvent{{
			EventId:               "b-1",
			RequestUuid:           "req-1",
			ReservationId:         "res-1",
			EventType:             aigwv1.BillingEventType_BILLING_RESERVE,
			EstimatedAmountMicros: proto.Int64(500),
		}},
	})
	if err != nil {
		t.Fatalf("BillingIngest.Publish via proxy: %v", err)
	}
	if bAck.GetAccepted() != 1 || billingProxy.requestsTotal.Load() != 1 || usageProxy.requestsTotal.Load() != 1 {
		t.Fatalf("unexpected billing ack=%+v usageReqs=%d billingReqs=%d", bAck, usageProxy.requestsTotal.Load(), billingProxy.requestsTotal.Load())
	}
}

func TestRenderBootstrapOverridesBasePorts(t *testing.T) {
	dir := t.TempDir()
	basePath := filepath.Join(dir, "base.yaml")
	baseYAML := `node:
  id: base-node
  cluster: test
admin:
  address: 127.0.0.1:9901
static_resources:
  listeners:
    - name: ai_ingress_http
      address: 0.0.0.0:10080
      filter_chains:
        - name: default
          filters:
            - name: envoy.filters.network.http_connection_manager
              typed_config:
                stat_prefix: ai_ingress_http
                rds:
                  route_config_name: ai_routes
                  ads: true
                http_filters:
                  - name: go_voy.filters.http.aigw
                  - name: envoy.filters.http.router
    - name: ai_ingress_https
      address: 0.0.0.0:10443
      tls:
        enabled: true
        server_certificate_secret: sds/ingress-tls
      filter_chains:
        - name: default
          filters:
            - name: envoy.filters.network.http_connection_manager
              typed_config:
                stat_prefix: ai_ingress_https
                rds:
                  route_config_name: ai_routes
                  ads: true
                http_filters:
                  - name: go_voy.filters.http.aigw
                  - name: envoy.filters.http.router
`
	if err := os.WriteFile(basePath, []byte(baseYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := RenderBootstrap(BootstrapOptions{
		BaseBootstrapPath: basePath,
		XDSProxyAddress:   "127.0.0.1:15010",
		HTTPPort:          8080,
		HTTPSPort:         8443,
	})
	if err != nil {
		t.Fatalf("RenderBootstrap: %v", err)
	}
	rendered := string(out)
	if !strings.Contains(rendered, "0.0.0.0:8080") {
		t.Fatalf("expected HTTP port 8080 in rendered bootstrap:\n%s", rendered)
	}
	if !strings.Contains(rendered, "0.0.0.0:8443") {
		t.Fatalf("expected HTTPS port 8443 in rendered bootstrap:\n%s", rendered)
	}
}
