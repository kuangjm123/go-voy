package decode

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"testing"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	tlsv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/transport_sockets/tls/v3"

	"go-voy/pkg/secret"
)

func testPEMPair(t *testing.T) (certPEM, keyPEM []byte) {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test.local"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		IsCA:         true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(priv)})
	return certPEM, keyPEM
}

func TestDecodeSDSValidAndInvalid(t *testing.T) {
	certPEM, keyPEM := testPEMPair(t)

	// Valid generic secret
	g, err := Secret(&tlsv3.Secret{
		Name: "cred/openai-1",
		Type: &tlsv3.Secret_GenericSecret{
			GenericSecret: &tlsv3.GenericSecret{
				Secret: &corev3.DataSource{
					Specifier: &corev3.DataSource_InlineBytes{InlineBytes: []byte("sk-123")},
				},
			},
		},
	})
	if err != nil || g.Kind != secret.KindGeneric || string(g.Generic) != "sk-123" {
		t.Fatalf("decode generic: entry=%+v err=%v", g, err)
	}

	// Valid TLS certificate
	tc, err := Secret(&tlsv3.Secret{
		Name: "tls/client",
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
	})
	if err != nil || tc.Kind != secret.KindTLSCertificate {
		t.Fatalf("decode tls_certificate: err=%v", err)
	}

	// Valid validation context
	vc, err := Secret(&tlsv3.Secret{
		Name: "tls/ca",
		Type: &tlsv3.Secret_ValidationContext{
			ValidationContext: &tlsv3.CertificateValidationContext{
				TrustedCa: &corev3.DataSource{
					Specifier: &corev3.DataSource_InlineBytes{InlineBytes: certPEM},
				},
			},
		},
	})
	if err != nil || vc.Kind != secret.KindValidationContext || vc.RootCAs == nil {
		t.Fatalf("decode validation_context: err=%v", err)
	}

	invalidCases := []struct {
		name string
		in   *tlsv3.Secret
	}{
		{
			name: "missing name",
			in:   &tlsv3.Secret{},
		},
		{
			name: "empty generic payload",
			in: &tlsv3.Secret{
				Name: "cred/empty",
				Type: &tlsv3.Secret_GenericSecret{
					GenericSecret: &tlsv3.GenericSecret{
						Secret: &corev3.DataSource{
							Specifier: &corev3.DataSource_InlineBytes{InlineBytes: nil},
						},
					},
				},
			},
		},
		{
			name: "filename forbidden",
			in: &tlsv3.Secret{
				Name: "cred/file",
				Type: &tlsv3.Secret_GenericSecret{
					GenericSecret: &tlsv3.GenericSecret{
						Secret: &corev3.DataSource{
							Specifier: &corev3.DataSource_Filename{Filename: "/etc/passwd"},
						},
					},
				},
			},
		},
		{
			name: "invalid PEM in validation_context",
			in: &tlsv3.Secret{
				Name: "tls/badca",
				Type: &tlsv3.Secret_ValidationContext{
					ValidationContext: &tlsv3.CertificateValidationContext{
						TrustedCa: &corev3.DataSource{
							Specifier: &corev3.DataSource_InlineString{InlineString: "not-a-pem"},
						},
					},
				},
			},
		},
		{
			name: "missing private key",
			in: &tlsv3.Secret{
				Name: "tls/nokey",
				Type: &tlsv3.Secret_TlsCertificate{
					TlsCertificate: &tlsv3.TlsCertificate{
						CertificateChain: &corev3.DataSource{
							Specifier: &corev3.DataSource_InlineBytes{InlineBytes: certPEM},
						},
					},
				},
			},
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Secret(tc.in); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}
