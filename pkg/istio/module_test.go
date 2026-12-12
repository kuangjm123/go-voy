package istio

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go-voy/pkg/config"
	"go-voy/pkg/router"
	"go-voy/pkg/stats"
	"go-voy/pkg/upstream"
)

func writeSelfSignedCert(t *testing.T, dir string) (certPath, keyPath string) {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "govoy-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		IsCA:         true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	certPath = filepath.Join(dir, "cert.pem")
	keyPath = filepath.Join(dir, "key.pem")
	certFile, err := os.Create(certPath)
	if err != nil {
		t.Fatal(err)
	}
	defer certFile.Close()
	if err := pem.Encode(certFile, &pem.Block{Type: "CERTIFICATE", Bytes: der}); err != nil {
		t.Fatal(err)
	}
	keyFile, err := os.Create(keyPath)
	if err != nil {
		t.Fatal(err)
	}
	defer keyFile.Close()
	if err := pem.Encode(keyFile, &pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(priv)}); err != nil {
		t.Fatal(err)
	}
	return certPath, keyPath
}

func TestModuleTLSMaterialAndRequiredTypes(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath := writeSelfSignedCert(t, dir)

	reg := stats.NewRegistry()
	cm := upstream.NewManager(reg.Scope(""))
	defer cm.Close()

	mod, err := New(Options{
		Node: config.Node{ID: "node-1", Cluster: "prod"},
		ADS: &config.ADSConfig{
			Address:    "127.0.0.1:18010",
			ServerName: "ads.internal",
			TLS: &config.ADSTLSConfig{
				CAFile:   certPath,
				CertFile: certPath,
				KeyFile:  keyPath,
			},
			RequiredTypes: []string{"CDS", "RDS"},
		},
		Clusters:     cm,
		RouteHandles: map[string]*router.ProviderHandle{"ai_routes": router.NewProviderHandle(nil)},
		Registry:     reg,
	})
	if err != nil {
		t.Fatalf("New with mTLS: %v", err)
	}
	if mod.Ready() {
		t.Fatal("module should not be Ready before initial sync")
	}

	// Requiring RDS when no listener configures RDS must fail.
	if _, err := New(Options{
		Node: config.Node{ID: "node-1", Cluster: "prod"},
		ADS: &config.ADSConfig{
			Address:       "127.0.0.1:18010",
			Insecure:      true,
			RequiredTypes: []string{"CDS", "RDS"},
		},
		Clusters: cm,
		Registry: reg,
	}); err == nil {
		t.Fatal("expected error when RDS is required without any RDS handle")
	}
}
