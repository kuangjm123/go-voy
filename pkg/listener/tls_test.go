package listener

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"testing"
	"time"

	"go-voy/pkg/network"
	"go-voy/pkg/secret"
	"go-voy/pkg/stats"
)

func genSelfSignedCert(t *testing.T, cn string, isCA bool, parentCert *x509.Certificate, parentKey *ecdsa.PrivateKey) (certPEM, keyPEM []byte, parsed *x509.Certificate, key *ecdsa.PrivateKey) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	serial, _ := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		DNSNames:              []string{"localhost", cn},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	if isCA {
		tmpl.IsCA = true
		tmpl.KeyUsage |= x509.KeyUsageCertSign
	}
	signCert, signKey := tmpl, priv
	if parentCert != nil {
		signCert, signKey = parentCert, parentKey
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, signCert, &priv.PublicKey, signKey)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	parsedCert, _ := x509.ParseCertificate(der)
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, _ := x509.MarshalECPrivateKey(priv)
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM, parsedCert, priv
}

type echoNetworkFilter struct {
	network.PassThroughFilter
	cb network.FilterCallbacks
}

func TestListenerSDSCertHotRotationAndMTLS(t *testing.T) {
	caPEM, _, caCert, caKey := genSelfSignedCert(t, "test-ca", true, nil, nil)
	cert1PEM, key1PEM, _, _ := genSelfSignedCert(t, "srv-v1.local", false, caCert, caKey)
	cert2PEM, key2PEM, _, _ := genSelfSignedCert(t, "srv-v2.local", false, caCert, caKey)
	clientPEM, clientKeyPEM, _, _ := genSelfSignedCert(t, "client-1", false, caCert, caKey)

	store := secret.NewStore()
	c1, err := tls.X509KeyPair(cert1PEM, key1PEM)
	if err != nil {
		t.Fatalf("X509KeyPair 1: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM)

	_ = store.Sync("v1", []secret.Entry{
		{Name: "sds/server", Kind: secret.KindTLSCertificate, Cert: c1},
		{Name: "sds/ca", Kind: secret.KindValidationContext, RootCAs: pool},
	})

	reg := stats.NewRegistry()
	ln, err := New(ListenerConfig{
		Name:    "tls_sds",
		Address: "127.0.0.1:0",
		TLS: &TLSConfig{
			Enabled:                 true,
			ServerCertificateSecret: "sds/server",
			ValidationContextSecret: "sds/ca",
			RequireClientCert:       true,
			Secrets:                 store,
		},
		FilterChains: []FilterChainConfig{{
			Name: "echo",
			Filters: []network.FilterFactory{func(cb network.FilterCallbacks) network.Filter {
				return &echoNetworkFilter{cb: cb}
			}},
		}},
	}, reg)
	if err != nil {
		t.Fatalf("listener.New: %v", err)
	}
	ln.Start()
	defer ln.Close()
	addr := ln.ln.Addr().String()

	clientCert, err := tls.X509KeyPair(clientPEM, clientKeyPEM)
	if err != nil {
		t.Fatalf("client X509KeyPair: %v", err)
	}

	// Unauthenticated client (no client cert) must fail handshake.
	badConn, err := tls.Dial("tcp", addr, &tls.Config{RootCAs: pool})
	if err == nil {
		// mTLS rejection surfaces on first Read/Write in TLS 1.3.
		_, rerr := badConn.Read(make([]byte, 1))
		_ = badConn.Close()
		if rerr == nil {
			t.Fatalf("expected handshake/read error when client cert omitted under mTLS")
		}
	}

	// Connect with client cert and keep connection open during cert rotation.
	conn1, err := tls.Dial("tcp", addr, &tls.Config{
		RootCAs:      pool,
		Certificates: []tls.Certificate{clientCert},
	})
	if err != nil {
		t.Fatalf("tls.Dial 1: %v", err)
	}
	defer conn1.Close()
	if cn := conn1.ConnectionState().PeerCertificates[0].Subject.CommonName; cn != "srv-v1.local" {
		t.Fatalf("expected srv-v1.local on first handshake, got %q", cn)
	}

	// Rotate server certificate in SDS Store to srv-v2.local without restarting Listener.
	c2, _ := tls.X509KeyPair(cert2PEM, key2PEM)
	_ = store.Sync("v2", []secret.Entry{
		{Name: "sds/server", Kind: secret.KindTLSCertificate, Cert: c2},
		{Name: "sds/ca", Kind: secret.KindValidationContext, RootCAs: pool},
	})

	// New connection sees srv-v2.local immediately; existing conn1 remains healthy.
	conn2, err := tls.Dial("tcp", addr, &tls.Config{
		RootCAs:      pool,
		Certificates: []tls.Certificate{clientCert},
	})
	if err != nil {
		t.Fatalf("tls.Dial 2 after rotation: %v", err)
	}
	defer conn2.Close()
	if cn := conn2.ConnectionState().PeerCertificates[0].Subject.CommonName; cn != "srv-v2.local" {
		t.Fatalf("expected rotated srv-v2.local on second handshake, got %q", cn)
	}
	if _, err := conn1.Write([]byte("ping")); err != nil {
		t.Fatalf("existing connection broke on SDS rotation: %v", err)
	}
}

func TestListenerMaxConcurrentConnections(t *testing.T) {
	reg := stats.NewRegistry()
	blockCh := make(chan struct{})
	ln, err := New(ListenerConfig{
		Name:                     "capped",
		Address:                  "127.0.0.1:0",
		MaxConcurrentConnections: 2,
		FilterChains: []FilterChainConfig{{
			Name: "hold",
			Filters: []network.FilterFactory{func(cb network.FilterCallbacks) network.Filter {
				return &echoNetworkFilter{cb: cb}
			}},
		}},
	}, reg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ln.Start()
	defer ln.Close()
	defer close(blockCh)
	addr := ln.ln.Addr().String()

	c1, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial 1: %v", err)
	}
	defer c1.Close()
	c2, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial 2: %v", err)
	}
	defer c2.Close()

	// Wait until both connections are tracked.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if ln.Snapshot().ActiveConnections >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	c3, err := net.Dial("tcp", addr)
	if err == nil {
		_ = c3.SetReadDeadline(time.Now().Add(time.Second))
		buf := make([]byte, 8)
		_, rerr := c3.Read(buf)
		_ = c3.Close()
		if rerr != io.EOF && !bytes.Contains([]byte(rerr.Error()), []byte("closed")) && !bytes.Contains([]byte(rerr.Error()), []byte("reset")) {
			t.Fatalf("expected c3 to be closed immediately on overflow, got err=%v", rerr)
		}
	}

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if ln.stats.cxOverflow.Value() >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if ln.stats.cxOverflow.Value() < 1 {
		t.Fatalf("expected downstream_cx_overflow >= 1, got %d", ln.stats.cxOverflow.Value())
	}
}
