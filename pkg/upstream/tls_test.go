package upstream

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	nethttp "net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go-voy/pkg/config"
	"go-voy/pkg/secret"
	"go-voy/pkg/stats"
)

type testPKI struct {
	caCert    *x509.Certificate
	caKey     *rsa.PrivateKey
	caPEM     []byte
	caPool    *x509.CertPool
	srvCert   tls.Certificate
	cliCert   tls.Certificate
	cliCertPB []byte
	cliKeyPB  []byte
}

func newTestPKI(t *testing.T, dnsName string) *testPKI {
	t.Helper()
	caKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, _ := x509.ParseCertificate(caDER)
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caPool := x509.NewCertPool()
	caPool.AppendCertsFromPEM(caPEM)

	issueLeaf := func(cn string, dns []string, ips []net.IP, usage x509.ExtKeyUsage, serial int64) (tls.Certificate, []byte, []byte) {
		k, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: cn},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
			ExtKeyUsage:  []x509.ExtKeyUsage{usage},
			DNSNames:     dns,
			IPAddresses:  ips,
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &k.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		cPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
		kPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(k)})
		cert, err := tls.X509KeyPair(cPEM, kPEM)
		if err != nil {
			t.Fatal(err)
		}
		return cert, cPEM, kPEM
	}

	srvCert, _, _ := issueLeaf(dnsName, []string{dnsName}, []net.IP{net.ParseIP("127.0.0.1")}, x509.ExtKeyUsageServerAuth, 2)
	cliCert, cliCPEM, cliKPEM := issueLeaf("govoy-client", nil, nil, x509.ExtKeyUsageClientAuth, 3)
	return &testPKI{
		caCert:    caCert,
		caKey:     caKey,
		caPEM:     caPEM,
		caPool:    caPool,
		srvCert:   srvCert,
		cliCert:   cliCert,
		cliCertPB: cliCPEM,
		cliKeyPB:  cliKPEM,
	}
}

func TestUpstreamHTTPSAndMTLS(t *testing.T) {
	pki := newTestPKI(t, "api.openai.test")
	otherPKI := newTestPKI(t, "api.openai.test")

	var seenCN atomic.Value
	srv := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		if r.TLS != nil && len(r.TLS.PeerCertificates) > 0 {
			seenCN.Store(r.TLS.PeerCertificates[0].Subject.CommonName)
		}
		_, _ = w.Write([]byte("tls-ok"))
	}))
	srv.TLS = &tls.Config{
		Certificates: []tls.Certificate{pki.srvCert},
		ClientCAs:    pki.caPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}
	srv.StartTLS()
	defer srv.Close()

	h, p := hostPortOf(t, srv.URL)
	secrets := secret.NewStore()
	eCA := secret.Entry{Name: "tls/ca", Kind: secret.KindValidationContext, RootCAs: pki.caPool}
	eCA.SetDigest(secret.ComputeDigest(secret.KindValidationContext, pki.caPEM))
	eCli := secret.Entry{Name: "tls/client", Kind: secret.KindTLSCertificate, Cert: pki.cliCert}
	eCli.SetDigest(secret.ComputeDigest(secret.KindTLSCertificate, pki.cliCertPB, pki.cliKeyPB))
	if err := secrets.Upsert("v1", eCA); err != nil {
		t.Fatal(err)
	}
	if err := secrets.Upsert("v1", eCli); err != nil {
		t.Fatal(err)
	}

	mgr := NewManager(stats.NewRegistry().Scope(""))
	mgr.SetSecretStore(secrets)
	defer mgr.Close()

	cfg := makeClusterConfig("openai_tls", h, p, 4)
	cfg.TLS = &config.UpstreamTLSConfig{
		Enabled:                 true,
		SNI:                     "api.openai.test",
		ValidationContextSecret: "tls/ca",
		ClientCertificateSecret: "tls/client",
	}
	if err := mgr.UpsertDynamic(cfg); err != nil {
		t.Fatalf("UpsertDynamic: %v", err)
	}

	cluster := mgr.Get("openai_tls")
	host := cluster.PickHost(&LBContext{Attempt: 1})
	req, _ := nethttp.NewRequest(nethttp.MethodGet, "https://api.openai.test/", nil)
	req.Host = "api.openai.test"
	resp, err := host.RoundTrip(context.Background(), req)
	if err != nil {
		t.Fatalf("mTLS RoundTrip failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "tls-ok" {
		t.Fatalf("body = %q, want tls-ok", body)
	}
	if got, _ := seenCN.Load().(string); got != "govoy-client" {
		t.Fatalf("server saw client CN = %q, want govoy-client", got)
	}

	// Wrong CA must fail verification.
	badCA := secret.Entry{Name: "tls/bad-ca", Kind: secret.KindValidationContext, RootCAs: otherPKI.caPool}
	badCA.SetDigest(secret.ComputeDigest(secret.KindValidationContext, otherPKI.caPEM))
	if err := secrets.Upsert("v2", badCA); err != nil {
		t.Fatal(err)
	}
	cfgBad := makeClusterConfig("openai_bad_ca", h, p, 4)
	cfgBad.TLS = &config.UpstreamTLSConfig{
		Enabled:                 true,
		SNI:                     "api.openai.test",
		ValidationContextSecret: "tls/bad-ca",
		ClientCertificateSecret: "tls/client",
	}
	if err := mgr.UpsertDynamic(cfgBad); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Get("openai_bad_ca").PickHost(&LBContext{Attempt: 1}).RoundTrip(context.Background(), req); err == nil {
		t.Fatal("expected TLS verification error with wrong CA")
	}
}

func TestTLSRotationDrainsStaleIdleConnsAndMaxResponseBytes(t *testing.T) {
	pki1 := newTestPKI(t, "api.rotate.test")
	pki2 := newTestPKI(t, "api.rotate.test")

	var activePKI atomic.Pointer[testPKI]
	activePKI.Store(pki1)
	var handshakes atomic.Int32

	srv := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		if r.URL.Path == "/big" {
			_, _ = w.Write([]byte(strings.Repeat("x", 1024)))
			return
		}
		_, _ = w.Write([]byte("ok"))
	}))
	srv.TLS = &tls.Config{
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			handshakes.Add(1)
			cur := activePKI.Load()
			return &tls.Config{
				Certificates: []tls.Certificate{cur.srvCert},
				ClientCAs:    cur.caPool,
				ClientAuth:   tls.RequireAndVerifyClientCert,
			}, nil
		},
	}
	srv.StartTLS()
	defer srv.Close()

	h, p := hostPortOf(t, srv.URL)
	secrets := secret.NewStore()
	syncPKI := func(ver string, pki *testPKI) {
		ca := secret.Entry{Name: "tls/ca", Kind: secret.KindValidationContext, RootCAs: pki.caPool}
		ca.SetDigest(secret.ComputeDigest(secret.KindValidationContext, pki.caPEM))
		cli := secret.Entry{Name: "tls/cli", Kind: secret.KindTLSCertificate, Cert: pki.cliCert}
		cli.SetDigest(secret.ComputeDigest(secret.KindTLSCertificate, pki.cliCertPB, pki.cliKeyPB))
		if err := secrets.Upsert(ver, ca); err != nil {
			t.Fatal(err)
		}
		if err := secrets.Upsert(ver, cli); err != nil {
			t.Fatal(err)
		}
	}
	syncPKI("v1", pki1)

	mgr := NewManager(stats.NewRegistry().Scope(""))
	mgr.SetSecretStore(secrets)
	defer mgr.Close()

	cfg := makeClusterConfig("rotate_tls", h, p, 1)
	cfg.MaxResponseBytes = 128
	cfg.TLS = &config.UpstreamTLSConfig{
		Enabled:                 true,
		SNI:                     "api.rotate.test",
		ValidationContextSecret: "tls/ca",
		ClientCertificateSecret: "tls/cli",
	}
	if err := mgr.UpsertDynamic(cfg); err != nil {
		t.Fatal(err)
	}

	host := mgr.Get("rotate_tls").PickHost(&LBContext{Attempt: 1})
	req, _ := nethttp.NewRequest(nethttp.MethodGet, "https://api.rotate.test/ok", nil)
	req.Host = "api.rotate.test"

	// First request dials & caches idle TLS conn at gen1.
	resp, err := host.RoundTrip(context.Background(), req)
	if err != nil {
		t.Fatalf("first RoundTrip: %v", err)
	}
	_ = resp.Body.Close()

	// Second request reuses idle conn (handshake count stays 1).
	resp, err = host.RoundTrip(context.Background(), req)
	if err != nil {
		t.Fatalf("second RoundTrip: %v", err)
	}
	_ = resp.Body.Close()
	if handshakes.Load() != 1 {
		t.Fatalf("handshakes = %d, want 1 on idle reuse", handshakes.Load())
	}

	// Rotate server and client PKI; idle conn from gen1 must be discarded and re-dialed.
	activePKI.Store(pki2)
	syncPKI("v2", pki2)

	resp, err = host.RoundTrip(context.Background(), req)
	if err != nil {
		t.Fatalf("post-rotation RoundTrip failed: %v", err)
	}
	_ = resp.Body.Close()
	if handshakes.Load() != 2 {
		t.Fatalf("handshakes after TLS rotation = %d, want 2", handshakes.Load())
	}

	// MaxResponseBytes enforcement.
	bigReq, _ := nethttp.NewRequest(nethttp.MethodGet, "https://api.rotate.test/big", nil)
	bigReq.Host = "api.rotate.test"
	if _, err := host.RoundTrip(context.Background(), bigReq); err == nil || !strings.Contains(err.Error(), "max_response_bytes") {
		t.Fatalf("expected max_response_bytes error, got %v", err)
	}
}
