package secret

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"strings"
	"sync"
	"testing"
	"time"
)

func testCertPair(t *testing.T, cn string) (tls.Certificate, *x509.CertPool, []byte, []byte) {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		IsCA:         true,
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
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(certPEM) {
		t.Fatal("append cert failed")
	}
	return cert, pool, certPEM, keyPEM
}

func TestSecretStoreRedactionAndRotation(t *testing.T) {
	store := NewStore()
	const rawKey1 = "sk-secret-value-one"
	const rawKey2 = "sk-secret-value-two"

	cert, pool, certPEM, keyPEM := testCertPair(t, "client.local")

	e1 := Entry{Name: "cred/openai", Kind: KindGeneric, Generic: []byte(rawKey1)}
	e2 := Entry{Name: "tls/client", Kind: KindTLSCertificate, Cert: cert}
	e2.SetDigest(ComputeDigest(KindTLSCertificate, certPEM, keyPEM))
	e3 := Entry{Name: "tls/ca", Kind: KindValidationContext, RootCAs: pool}
	e3.SetDigest(ComputeDigest(KindValidationContext, certPEM))

	for _, e := range []Entry{e1, e2, e3} {
		if err := store.Upsert("v1", e); err != nil {
			t.Fatalf("Upsert v1: %v", err)
		}
	}

	got1, gen1, ok := store.GetGeneric("cred/openai")
	if !ok || string(got1) != rawKey1 {
		t.Fatalf("GetGeneric = %q, %v", string(got1), ok)
	}
	// Mutating returned slice must not affect store.
	got1[0] = 'X'
	got1Again, _, _ := store.GetGeneric("cred/openai")
	if string(got1Again) != rawKey1 {
		t.Fatal("store mutated by caller")
	}

	// Idempotent re-upsert with identical content preserves generation.
	for _, e := range []Entry{e1, e2, e3} {
		if err := store.Upsert("v2", e); err != nil {
			t.Fatalf("Upsert v2: %v", err)
		}
	}
	_, genAfterSame, _ := store.GetGeneric("cred/openai")
	if genAfterSame != gen1 {
		t.Fatalf("generation changed on identical content: %d -> %d", gen1, genAfterSame)
	}

	// Rotation increments generation.
	e1Rot := Entry{Name: "cred/openai", Kind: KindGeneric, Generic: []byte(rawKey2)}
	if err := store.Upsert("v3", e1Rot); err != nil {
		t.Fatalf("Upsert v3: %v", err)
	}
	got2, gen2, ok := store.GetGeneric("cred/openai")
	if !ok || string(got2) != rawKey2 || gen2 <= gen1 {
		t.Fatalf("rotated secret = %q gen=%d (prev=%d)", string(got2), gen2, gen1)
	}

	// Redaction check on Entry.String, Entry.MarshalJSON, and SnapshotRedacted.
	if strings.Contains(e1Rot.String(), rawKey2) || strings.Contains(fmt.Sprintf("%+v", e1Rot), rawKey2) {
		t.Fatalf("Entry.String leaked secret: %s", e1Rot.String())
	}
	b, err := json.Marshal(e1Rot)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), rawKey2) {
		t.Fatalf("Entry.MarshalJSON leaked secret: %s", string(b))
	}
	snapJSON, _ := json.Marshal(store.SnapshotRedacted())
	if strings.Contains(string(snapJSON), rawKey2) || strings.Contains(string(snapJSON), rawKey1) {
		t.Fatalf("SnapshotRedacted leaked secret: %s", string(snapJSON))
	}

	// Concurrent reads during rotation.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_, _, _ = store.GetGeneric("cred/openai")
				_, _, _ = store.GetTLSCertificate("tls/client")
				_, _, _ = store.GetValidationContext("tls/ca")
				_ = store.SnapshotRedacted()
			}
		}(i)
	}
	wg.Wait()
}
