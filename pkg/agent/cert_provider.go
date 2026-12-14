// Package agent implements the Higress pilot-agent equivalent for go-voy:
// SPIFFE certificate issuance & rotation, local xDS Proxy, bootstrap rendering,
// child process supervision, readiness aggregation, and Prometheus metrics.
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
	"errors"
	"fmt"
	"log"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"

	cav1 "go-voy/api/ca/v1"
)

// CertOptions configures the dynamic SPIFFE CertProvider.
type CertOptions struct {
	CAAddress        string
	CAServerName     string
	RootCAFile       string
	TokenFile        string
	JoinToken        string
	NodeID           string
	SPIFFEID         string
	RenewBeforeRatio float64
	RequestedTTL     time.Duration
	DialOptions      []grpc.DialOption
}

// CertStats exposes certificate lifecycle metrics.
type CertStats struct {
	Ready             bool   `json:"ready"`
	SPIFFEID          string `json:"spiffe_id"`
	ExpiryUnix        int64  `json:"expiry_unix"`
	RenewSuccessTotal uint64 `json:"renew_success_total"`
	RenewFailureTotal uint64 `json:"renew_failure_total"`
}

// CertProvider fetches and automatically renews short-lived SPIFFE client
// certificates from the control-plane CA.
type CertProvider struct {
	opts       CertOptions
	rootPool   *x509.CertPool
	cert       atomic.Pointer[tls.Certificate]
	expiryUnix atomic.Int64
	renewOK    atomic.Uint64
	renewErr   atomic.Uint64
}

// NewCertProvider constructs a CertProvider and validates the Root CA bundle.
func NewCertProvider(opts CertOptions) (*CertProvider, error) {
	if strings.TrimSpace(opts.CAAddress) == "" {
		return nil, errors.New("agent: ca_address is required")
	}
	if strings.TrimSpace(opts.RootCAFile) == "" {
		return nil, errors.New("agent: root_ca_file is required")
	}
	if opts.RenewBeforeRatio <= 0 || opts.RenewBeforeRatio >= 1 {
		opts.RenewBeforeRatio = 0.3
	}
	if opts.RequestedTTL <= 0 {
		opts.RequestedTTL = 24 * time.Hour
	}
	caBytes, err := os.ReadFile(opts.RootCAFile)
	if err != nil {
		return nil, fmt.Errorf("agent: read root_ca_file %q: %w", opts.RootCAFile, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caBytes) {
		return nil, fmt.Errorf("agent: invalid PEM in root_ca_file %q", opts.RootCAFile)
	}
	return &CertProvider{opts: opts, rootPool: pool}, nil
}

// EnsureInitial fetches the initial certificate with exponential backoff until
// it succeeds or ctx is canceled.
func (p *CertProvider) EnsureInitial(ctx context.Context) error {
	backoff := 200 * time.Millisecond
	for {
		if err := p.FetchOnce(ctx); err == nil {
			return nil
		} else if ctx.Err() != nil {
			return ctx.Err()
		} else {
			log.Printf("govoy-agent: initial cert fetch failed (retrying in %s): %v", backoff, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		if backoff < 5*time.Second {
			backoff *= 2
		}
	}
}

// FetchOnce generates an in-memory ECDSA P-256 key + CSR and requests a
// signed certificate chain from the control-plane CA.
func (p *CertProvider) FetchOnce(ctx context.Context) error {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	u, err := url.Parse(p.opts.SPIFFEID)
	if err != nil {
		return fmt.Errorf("invalid spiffe_id %q: %w", p.opts.SPIFFEID, err)
	}
	csrDER, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{
		Subject: pkix.Name{CommonName: p.opts.SPIFFEID},
		URIs:    []*url.URL{u},
	}, priv)
	if err != nil {
		return err
	}
	csrPEM := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csrDER}))

	tok, err := p.readToken()
	if err != nil {
		return err
	}

	tlsCreds := credentials.NewTLS(&tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    p.rootPool,
		ServerName: p.opts.CAServerName,
	})
	dialOpts := append([]grpc.DialOption{grpc.WithTransportCredentials(tlsCreds)}, p.opts.DialOptions...)
	conn, err := grpc.NewClient(p.opts.CAAddress, dialOpts...)
	if err != nil {
		return fmt.Errorf("dial ca %s: %w", p.opts.CAAddress, err)
	}
	defer conn.Close()

	callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	mdPairs := []string{"authorization", "Bearer " + tok}
	if p.opts.NodeID != "" {
		mdPairs = append(mdPairs, "x-aigw-node-id", p.opts.NodeID)
	}
	callCtx = metadata.NewOutgoingContext(callCtx, metadata.Pairs(mdPairs...))

	resp, err := cav1.NewCertificateAuthorityClient(conn).CreateCertificate(callCtx, &cav1.CreateCertificateRequest{
		CsrPem:          csrPEM,
		ValiditySeconds: int64(p.opts.RequestedTTL.Seconds()),
	})
	if err != nil {
		p.renewErr.Add(1)
		return err
	}
	if len(resp.GetCertChainPem()) == 0 {
		p.renewErr.Add(1)
		return errors.New("empty cert chain from CA")
	}

	chainPEM := []byte(strings.Join(resp.GetCertChainPem(), "\n"))
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		return err
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	tlsCert, err := tls.X509KeyPair(chainPEM, keyPEM)
	if err != nil {
		p.renewErr.Add(1)
		return fmt.Errorf("assemble keypair: %w", err)
	}
	leaf, err := x509.ParseCertificate(tlsCert.Certificate[0])
	if err != nil {
		p.renewErr.Add(1)
		return fmt.Errorf("parse leaf cert: %w", err)
	}
	tlsCert.Leaf = leaf

	p.cert.Store(&tlsCert)
	p.expiryUnix.Store(leaf.NotAfter.Unix())
	p.renewOK.Add(1)
	return nil
}

// RunRotation runs the background certificate renewal loop until ctx is canceled.
func (p *CertProvider) RunRotation(ctx context.Context) {
	for {
		wait := p.nextRenewDelay()
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
			if err := p.FetchOnce(ctx); err != nil && ctx.Err() == nil {
				log.Printf("govoy-agent: cert renewal failed: %v", err)
			}
		}
	}
}

func (p *CertProvider) nextRenewDelay() time.Duration {
	c := p.cert.Load()
	if c == nil || c.Leaf == nil {
		return 5 * time.Second
	}
	life := c.Leaf.NotAfter.Sub(c.Leaf.NotBefore)
	renewAt := c.Leaf.NotAfter.Add(-time.Duration(float64(life) * p.opts.RenewBeforeRatio))
	d := time.Until(renewAt)
	if d < time.Second {
		return time.Second
	}
	return d
}

// Ready reports whether a valid, non-expired client certificate is loaded.
func (p *CertProvider) Ready() bool {
	c := p.cert.Load()
	return c != nil && c.Leaf != nil && time.Now().Before(c.Leaf.NotAfter)
}

// ClientTLSConfig returns a dynamic mTLS client tls.Config using GetClientCertificate.
func (p *CertProvider) ClientTLSConfig(serverName string) *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    p.rootPool,
		ServerName: serverName,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			c := p.cert.Load()
			if c == nil {
				return nil, errors.New("agent: no client certificate loaded")
			}
			return c, nil
		},
	}
}

// Stats returns certificate lifecycle metrics.
func (p *CertProvider) Stats() CertStats {
	return CertStats{
		Ready:             p.Ready(),
		SPIFFEID:          p.opts.SPIFFEID,
		ExpiryUnix:        p.expiryUnix.Load(),
		RenewSuccessTotal: p.renewOK.Load(),
		RenewFailureTotal: p.renewErr.Load(),
	}
}

func (p *CertProvider) readToken() (string, error) {
	if p.opts.TokenFile != "" {
		b, err := os.ReadFile(p.opts.TokenFile)
		if err != nil {
			return "", fmt.Errorf("agent: read token_file %q: %w", p.opts.TokenFile, err)
		}
		tok := strings.TrimSpace(string(b))
		if tok != "" {
			return tok, nil
		}
	}
	if p.opts.JoinToken != "" {
		return p.opts.JoinToken, nil
	}
	return "", errors.New("agent: neither token_file nor join_token is available")
}
