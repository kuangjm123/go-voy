package hcm

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go-voy/pkg/buffer"
	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/network"
	"go-voy/pkg/stats"
)

type fakeConn struct {
	net.Conn
	id uint64
}

func (c *fakeConn) ID() uint64 { return c.id }

type fakeCallbacks struct {
	conn       network.Connection
	ctx        context.Context
	cancel     context.CancelFunc
	writeErr   error
	writeCalls atomic.Int32
	closeCalls atomic.Int32
}

func newFakeCallbacks(conn network.Connection) *fakeCallbacks {
	ctx, cancel := context.WithCancel(context.Background())
	return &fakeCallbacks{conn: conn, ctx: ctx, cancel: cancel}
}

func (c *fakeCallbacks) Connection() network.Connection { return c.conn }
func (c *fakeCallbacks) Context() context.Context       { return c.ctx }
func (c *fakeCallbacks) Write([]byte) error {
	c.writeCalls.Add(1)
	return c.writeErr
}
func (c *fakeCallbacks) Close() error {
	c.closeCalls.Add(1)
	c.cancel()
	return nil
}

type countAndReplyFilter struct {
	voyhttp.PassThroughFilter
	decodeCalls  *atomic.Int32
	destroyCalls *atomic.Int32
	panicOnCall  bool
}

func (f *countAndReplyFilter) DecodeHeaders(ctx *voyhttp.StreamContext, _ voyhttp.HeaderMap, _ bool) voyhttp.FilterHeadersStatus {
	f.decodeCalls.Add(1)
	if f.panicOnCall {
		panic("boom")
	}
	ctx.SendLocalReply(200, "ok")
	return voyhttp.StopIterationHeaders
}

func (f *countAndReplyFilter) OnDestroy() {
	f.destroyCalls.Add(1)
}

// TestHCMWriteFailureStopsPipelinedRequests verifies that when writing the
// first response fails, buffered pipelined requests are never dispatched.
func TestHCMWriteFailureStopsPipelinedRequests(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	var decodeCalls, destroyCalls atomic.Int32
	factory := New(Config{StatPrefix: "test"}, []voyhttp.FilterFactory{
		func() voyhttp.StreamFilter {
			return &countAndReplyFilter{decodeCalls: &decodeCalls, destroyCalls: &destroyCalls}
		},
	}, nil, stats.NewRegistry())

	cb := newFakeCallbacks(&fakeConn{Conn: serverConn, id: 1})
	cb.writeErr = errors.New("broken pipe")
	mgr := factory(cb)
	mgr.OnNewConnection()

	pipelined := "GET /one HTTP/1.1\r\nHost: example.com\r\n\r\n" +
		"GET /two HTTP/1.1\r\nHost: example.com\r\n\r\n"
	mgr.OnData(buffer.FromBytes([]byte(pipelined)), false)

	if got := decodeCalls.Load(); got != 1 {
		t.Fatalf("decodeCalls = %d, want 1 (pipelined request must not run after write failure)", got)
	}
	if got := destroyCalls.Load(); got != 1 {
		t.Fatalf("destroyCalls = %d, want 1", got)
	}
	if got := cb.closeCalls.Load(); got == 0 {
		t.Fatal("expected connection close on write failure")
	}
}

// TestHCMFilterDestroyOnPanic verifies that defer DestroyFilters still runs
// even if a filter panics during DecodeHeaders.
func TestHCMFilterDestroyOnPanic(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	var decodeCalls, destroyCalls atomic.Int32
	factory := New(Config{StatPrefix: "test"}, []voyhttp.FilterFactory{
		func() voyhttp.StreamFilter {
			return &countAndReplyFilter{decodeCalls: &decodeCalls, destroyCalls: &destroyCalls, panicOnCall: true}
		},
	}, nil, stats.NewRegistry())

	cb := newFakeCallbacks(&fakeConn{Conn: serverConn, id: 2})
	mgr := factory(cb)
	mgr.OnNewConnection()

	recovered := false
	func() {
		defer func() {
			if recover() != nil {
				recovered = true
			}
		}()
		mgr.OnData(buffer.FromBytes([]byte("GET /panic HTTP/1.1\r\nHost: example.com\r\n\r\n")), false)
	}()

	if !recovered {
		t.Fatal("expected panic to propagate")
	}
	if got := destroyCalls.Load(); got != 1 {
		t.Fatalf("destroyCalls = %d, want 1 even when filter panics", got)
	}
}

type blockingCancelFilter struct {
	voyhttp.PassThroughFilter
	started  chan struct{}
	canceled chan error
}

func (f *blockingCancelFilter) DecodeHeaders(ctx *voyhttp.StreamContext, _ voyhttp.HeaderMap, _ bool) voyhttp.FilterHeadersStatus {
	close(f.started)
	select {
	case <-ctx.RequestContext().Done():
		f.canceled <- ctx.RequestContext().Err()
	case <-time.After(2 * time.Second):
		f.canceled <- errors.New("timed out waiting for downstream cancel")
	}
	ctx.SendLocalReply(499, "canceled")
	return voyhttp.StopIterationHeaders
}

// TestHCMDownstreamDisconnectCancelsStreamContext verifies that closing the
// downstream TCP socket while an upstream/filter call is blocked promptly
// cancels StreamContext.Context.
func TestHCMDownstreamDisconnectCancelsStreamContext(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	started := make(chan struct{})
	canceled := make(chan error, 1)

	hcmFactory := New(Config{StatPrefix: "test"}, []voyhttp.FilterFactory{
		func() voyhttp.StreamFilter {
			return &blockingCancelFilter{started: started, canceled: canceled}
		},
	}, nil, stats.NewRegistry())

	accepted := make(chan struct{})
	go func() {
		defer close(accepted)
		rawConn, err := ln.Accept()
		if err != nil {
			return
		}
		fm := network.NewFilterManager(network.NewConnection(rawConn, 1), []network.FilterFactory{hcmFactory})
		fm.Run()
	}()

	clientConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if _, err := clientConn.Write([]byte("GET /slow HTTP/1.1\r\nHost: example.com\r\n\r\n")); err != nil {
		t.Fatalf("write request: %v", err)
	}

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("filter never started")
	}

	// Simulate client aborting the connection mid-request.
	_ = clientConn.Close()

	select {
	case cancelErr := <-canceled:
		if !errors.Is(cancelErr, context.Canceled) {
			t.Fatalf("cancelErr = %v, want context.Canceled", cancelErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for filter cancellation")
	}

	select {
	case <-accepted:
	case <-time.After(2 * time.Second):
		t.Fatal("server connection loop did not exit after disconnect")
	}
}

type mockStreamingFilter struct {
	voyhttp.PassThroughFilter
	reader io.ReadCloser
}

func (f *mockStreamingFilter) DecodeHeaders(ctx *voyhttp.StreamContext, _ voyhttp.HeaderMap, _ bool) voyhttp.FilterHeadersStatus {
	ctx.Response = &voyhttp.Response{
		StatusCode: 200,
		Headers:    voyhttp.HeaderMap{"Content-Type": []string{"text/event-stream"}},
		BodyStream: f.reader,
	}
	return voyhttp.StopIterationHeaders
}

func TestHCMIncrementalStreamingDelivery(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	pr, pw := io.Pipe()
	hcmFactory := New(Config{StatPrefix: "stream"}, []voyhttp.FilterFactory{
		func() voyhttp.StreamFilter { return &mockStreamingFilter{reader: pr} },
	}, nil, stats.NewRegistry())

	accepted := make(chan struct{})
	go func() {
		defer close(accepted)
		rawConn, err := ln.Accept()
		if err != nil {
			return
		}
		fm := network.NewFilterManager(network.NewConnection(rawConn, 1), []network.FilterFactory{hcmFactory})
		fm.Run()
	}()

	clientConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer clientConn.Close()
	if _, err := clientConn.Write([]byte("POST /v1/chat/completions HTTP/1.1\r\nHost: example.com\r\nContent-Length: 2\r\n\r\n{}")); err != nil {
		t.Fatalf("write: %v", err)
	}

	// Write chunk 1 BEFORE chunk 2 exists and confirm client receives chunk 1 immediately.
	go func() {
		_, _ = pw.Write([]byte("data: first\n\n"))
	}()

	clientConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 4096)
	var acc strings.Builder
	for !strings.Contains(acc.String(), "data: first") {
		n, rerr := clientConn.Read(buf)
		if n > 0 {
			acc.Write(buf[:n])
		}
		if rerr != nil {
			t.Fatalf("read chunk 1: %v (got %q)", rerr, acc.String())
		}
	}

	// Now write chunk 2 and EOF.
	_, _ = pw.Write([]byte("data: [DONE]\n\n"))
	_ = pw.Close()

	for !strings.Contains(acc.String(), "[DONE]") {
		n, rerr := clientConn.Read(buf)
		if n > 0 {
			acc.Write(buf[:n])
		}
		if rerr != nil {
			t.Fatalf("read chunk 2: %v (got %q)", rerr, acc.String())
		}
	}
}

func TestTrustedProxiesHeaderScrubbing(t *testing.T) {
	trusted, err := ParseCIDRs([]string{"10.0.0.0/8", "127.0.0.1/32"})
	if err != nil {
		t.Fatalf("ParseCIDRs: %v", err)
	}

	// Untrusted peer: spoofed forwarding headers are stripped, X-Real-IP set to real IP.
	untrustedReq := &voyhttp.Request{
		Headers: voyhttp.HeaderMap{
			"X-Forwarded-For":   []string{"1.2.3.4"},
			"X-Forwarded-Proto": []string{"http"},
			"X-Forwarded-Host":  []string{"evil.example"},
			"X-Real-Ip":         []string{"1.2.3.4"},
		},
	}
	SanitizeForwardedHeaders(untrustedReq, "198.51.100.7:54321", trusted)
	if untrustedReq.Headers.Get("X-Forwarded-For") != "" || untrustedReq.Headers.Get("X-Forwarded-Proto") != "" {
		t.Fatalf("expected forged forwarded headers stripped, got %+v", untrustedReq.Headers)
	}
	if got := untrustedReq.Headers.Get("X-Real-Ip"); got != "198.51.100.7" {
		t.Fatalf("expected X-Real-IP 198.51.100.7, got %q", got)
	}

	// Trusted peer: forwarding chain preserved.
	trustedReq := &voyhttp.Request{
		Headers: voyhttp.HeaderMap{
			"X-Forwarded-For": []string{"203.0.113.9"},
		},
	}
	SanitizeForwardedHeaders(trustedReq, "10.2.3.4:1234", trusted)
	if got := trustedReq.Headers.Get("X-Forwarded-For"); got != "203.0.113.9" {
		t.Fatalf("expected trusted X-Forwarded-For preserved, got %q", got)
	}
}

func TestCORSPreflightAndResponseHeaders(t *testing.T) {
	corsCfg := &CORSConfig{
		AllowOrigins:     []string{"https://app.example.com"},
		AllowMethods:     []string{"POST", "OPTIONS"},
		AllowHeaders:     []string{"Authorization", "Content-Type"},
		MaxAge:           600,
		AllowCredentials: true,
	}

	preflight := &voyhttp.Request{
		Method: "OPTIONS",
		Headers: voyhttp.HeaderMap{
			"Origin":                         []string{"https://app.example.com"},
			"Access-Control-Request-Method":  []string{"POST"},
			"Access-Control-Request-Headers": []string{"Authorization"},
		},
	}
	handled, resp := HandleCORS(preflight, corsCfg)
	if !handled || resp == nil || resp.StatusCode != 204 {
		t.Fatalf("expected 204 preflight, got handled=%v resp=%+v", handled, resp)
	}
	if resp.Headers.Get("Access-Control-Allow-Origin") != "https://app.example.com" ||
		resp.Headers.Get("Access-Control-Allow-Credentials") != "true" {
		t.Fatalf("unexpected preflight headers: %+v", resp.Headers)
	}

	normalReq := &voyhttp.Request{
		Method:  "POST",
		Headers: voyhttp.HeaderMap{"Origin": []string{"https://app.example.com"}},
	}
	normalResp := &voyhttp.Response{StatusCode: 200, Headers: make(voyhttp.HeaderMap)}
	ApplyCORSHeaders(normalReq, normalResp, corsCfg)
	if normalResp.Headers.Get("Access-Control-Allow-Origin") != "https://app.example.com" {
		t.Fatalf("expected Access-Control-Allow-Origin on response, got %+v", normalResp.Headers)
	}
}
