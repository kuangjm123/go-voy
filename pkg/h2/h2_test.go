package h2

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	nethttp "net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/net/http2"

	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/stats"
)

type stubStreamFilter struct {
	voyhttp.PassThroughFilter
	onStreamStart func(ctx *voyhttp.StreamContext)
}

func (s *stubStreamFilter) DecodeHeaders(ctx *voyhttp.StreamContext, _ voyhttp.HeaderMap, _ bool) voyhttp.FilterHeadersStatus {
	if s.onStreamStart != nil {
		s.onStreamStart(ctx)
	}
	return voyhttp.ContinueHeaders
}

func testSelfSignedTLS(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	serial, _ := rand.Int(rand.Reader, big.NewInt(1<<60))
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		IsCA:         true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	cert, _ := x509.ParseCertificate(der)
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv}, pool
}

func TestHTTP2ConcurrentStreamsAndRSTCancel(t *testing.T) {
	var canceledStreams atomic.Int32
	srv, err := New(Config{
		StatPrefix: "test_h2",
		Registry:   stats.NewRegistry(),
		Factories: []voyhttp.FilterFactory{
			func() voyhttp.StreamFilter {
				return &stubStreamFilter{
					onStreamStart: func(ctx *voyhttp.StreamContext) {
						pr, pw := io.Pipe()
						go func() {
							defer pw.Close()
							if strings.Contains(ctx.Request.Path, "cancel") {
								_, _ = pw.Write([]byte("data: token1\n\n"))
								select {
								case <-ctx.RequestContext().Done():
									canceledStreams.Add(1)
									return
								case <-time.After(3 * time.Second):
									return
								}
							}
							_, _ = pw.Write([]byte("data: ok-1\n\n"))
							time.Sleep(15 * time.Millisecond)
							_, _ = pw.Write([]byte("data: ok-2\n\n"))
						}()
						ctx.Response = &voyhttp.Response{
							StatusCode: 200,
							Headers:    voyhttp.HeaderMap{"Content-Type": []string{"text/event-stream"}},
							BodyStream: pr,
						}
					},
				}
			},
		},
	})
	if err != nil {
		t.Fatalf("h2.New: %v", err)
	}
	defer func() { _ = srv.Close() }()

	cert, pool := testSelfSignedTLS(t)
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"h2"},
	})
	if err != nil {
		t.Fatalf("tls.Listen: %v", err)
	}
	defer ln.Close()

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go srv.ServeConn(c)
		}
	}()

	tr := &http2.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}}
	defer tr.CloseIdleConnections()
	client := &nethttp.Client{Transport: tr}

	// Cancel stream #1 after reading the first token while running 5 sibling streams concurrently on the same H2 connection.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		reqCtx, cancel := context.WithCancel(context.Background())
		req, _ := nethttp.NewRequestWithContext(reqCtx, nethttp.MethodPost, "https://"+ln.Addr().String()+"/v1/chat/completions?cancel=1", strings.NewReader(`{}`))
		resp, err := client.Do(req)
		if err != nil {
			cancel()
			t.Errorf("cancel stream request: %v", err)
			return
		}
		buf := make([]byte, 64)
		_, _ = resp.Body.Read(buf)
		cancel() // triggers HTTP/2 RST_STREAM
		_ = resp.Body.Close()
	}()

	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := client.Post("https://"+ln.Addr().String()+"/v1/chat/completions", "application/json", strings.NewReader(`{}`))
			if err != nil {
				t.Errorf("sibling stream failed: %v", err)
				return
			}
			body, err := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if err != nil && !errors.Is(err, io.EOF) {
				t.Errorf("read sibling stream: %v", err)
				return
			}
			if !strings.Contains(string(body), "data: ok-2") {
				t.Errorf("expected complete sibling SSE stream, got %q", body)
			}
		}()
	}
	wg.Wait()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if canceledStreams.Load() >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if canceledStreams.Load() != 1 {
		t.Fatalf("expected RST_STREAM cancellation to propagate to backend filter, count=%d", canceledStreams.Load())
	}
}
