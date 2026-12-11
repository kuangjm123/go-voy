// Package fake provides a scripted SotW ADS server for testing go-voy's ADS
// client and, in later M1 stages, the coordinator.
//
// Design properties the tests rely on:
//
//   - it listens on bufconn, so tests run without ports and in parallel;
//   - pushes made before a stream exists are queued FIFO and delivered to
//     whichever stream connects next, so tests never race the dial;
//   - every DiscoveryRequest is recorded, and any request carrying a nonce
//     is classified as an ACK or a NACK;
//   - nonces are deterministic ("n1", "n2", ...).
//
// It assumes at most one live stream at a time (a data plane client
// reconnects serially). Push while two streams overlap races by design;
// tests that kill a stream wait for the reconnect via WaitStreamCount
// before pushing again.
package fake

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	discoveryv3 "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"go-voy/pkg/xds"
)

const (
	bufSize   = 1024 * 1024
	pushQueue = 64

	// waitTimeout bounds every Wait* helper when no t.Deadline() exists.
	waitTimeout = 5 * time.Second
	// waitInterval is the polling period of the Wait* helpers.
	waitInterval = 2 * time.Millisecond
)

// RequestRecord is one observed DiscoveryRequest, in arrival order.
type RequestRecord struct {
	Type    string
	Version string
	Nonce   string
	Names   []string
	NACK    bool
	Error   string
	// NodePresent reports whether the request carried a node.
	NodePresent bool
}

// AckRecord is one observed ACK or NACK: a request that echoed a nonce.
type AckRecord struct {
	Type    string
	Version string
	Nonce   string
	NACK    bool
	Error   string
}

// Server is a scripted AggregatedDiscoveryService over bufconn.
type Server struct {
	discoveryv3.UnimplementedAggregatedDiscoveryServiceServer

	lis     *bufconn.Listener
	grpcSrv *grpc.Server

	// t is only used to read the test deadline; the server never calls
	// back into it from its own goroutines.
	t testing.TB

	// pushCh carries scripted responses to whichever stream is alive.
	// Buffered so Push never blocks before the first stream connects.
	pushCh   chan *discoveryv3.DiscoveryResponse
	nonceSeq atomic.Uint64
	delay    atomic.Int64 // nanoseconds; applied per pushed response
	streams  atomic.Int64 // completed + active stream count
	active   atomic.Int64 // currently serving stream count

	mu         sync.Mutex
	requests   []RequestRecord
	node       *corev3.Node
	activeStop chan struct{}
}

// New starts the fake server and registers its cleanup with t.
func New(t testing.TB) *Server {
	t.Helper()
	s := &Server{
		t:      t,
		lis:    bufconn.Listen(bufSize),
		pushCh: make(chan *discoveryv3.DiscoveryResponse, pushQueue),
	}
	s.grpcSrv = grpc.NewServer()
	discoveryv3.RegisterAggregatedDiscoveryServiceServer(s.grpcSrv, s)
	go func() { _ = s.grpcSrv.Serve(s.lis) }()
	t.Cleanup(func() {
		s.grpcSrv.Stop()
		_ = s.lis.Close()
	})
	return s
}

// ClientConn dials the fake over bufconn with insecure credentials.
func (s *Server) ClientConn(ctx context.Context) (*grpc.ClientConn, error) {
	return grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(s.Dialer()),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
}

// Dialer returns a context dialer for the underlying bufconn listener, so
// any gRPC client (the ads client under test included) can be pointed at
// this fake:
//
//	cfg.Address = "passthrough:///bufnet"
//	cfg.DialOptions = []grpc.DialOption{grpc.WithContextDialer(srv.Dialer())}
func (s *Server) Dialer() func(context.Context, string) (net.Conn, error) {
	return func(ctx context.Context, _ string) (net.Conn, error) {
		return s.lis.DialContext(ctx)
	}
}

// Push wraps msgs as Any resources (type URL derived from each message) and
// queues a response with the next deterministic nonce. It returns the nonce so
// tests can correlate NACKs with the exact response they rejected. It panics
// on a non-marshalable message: that is a bug in the test, not in the
// protocol.
func (s *Server) Push(typeURL xds.TypeURL, version string, msgs ...proto.Message) string {
	anys := make([]*anypb.Any, 0, len(msgs))
	for _, msg := range msgs {
		anyMsg, err := anypb.New(msg)
		if err != nil {
			panic(fmt.Sprintf("fake: wrap %T: %v", msg, err))
		}
		anys = append(anys, anyMsg)
	}
	return s.PushRaw(typeURL, version, anys...)
}

// PushRaw queues a response carrying the exact Anys given and returns the
// nonce. Use it to script protocol violations, e.g. an Any whose type URL
// differs from the response's.
func (s *Server) PushRaw(typeURL xds.TypeURL, version string, anys ...*anypb.Any) string {
	nonce := fmt.Sprintf("n%d", s.nonceSeq.Add(1))
	s.pushCh <- &discoveryv3.DiscoveryResponse{
		TypeUrl:     string(typeURL),
		VersionInfo: version,
		Nonce:       nonce,
		Resources:   anys,
	}
	return nonce
}

// KillStream terminates the currently active stream, which the client
// observes as an RPC error. A no-op when no stream is alive.
func (s *Server) KillStream() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.activeStop != nil {
		close(s.activeStop)
		s.activeStop = nil
	}
}

// SetPushDelay makes the active stream writer sleep d before every response,
// to widen race windows in backpressure tests.
func (s *Server) SetPushDelay(d time.Duration) { s.delay.Store(int64(d)) }

// StreamCount reports how many streams (including killed ones) have served.
func (s *Server) StreamCount() int64 { return s.streams.Load() }

// ActiveStreams reports how many stream handlers are currently serving.
// A test that killed a stream waits for ActiveStreams to drop before
// pushing again: both the old and the new handler consume the shared push
// channel for as long as both are alive, and a push landing in the dying
// one is lost with it.
func (s *Server) ActiveStreams() int64 { return s.active.Load() }

// WaitActiveStreams blocks until exactly n stream handlers are serving.
func (s *Server) WaitActiveStreams(t testing.TB, n int64) {
	t.Helper()
	deadline := s.deadline()
	for s.ActiveStreams() != n {
		if time.Now().After(deadline) {
			t.Fatalf("fake: active streams = %d, want %d", s.ActiveStreams(), n)
		}
		time.Sleep(waitInterval)
	}
}

// Node returns the first node seen on any stream, or nil.
func (s *Server) Node() *corev3.Node {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.node == nil {
		return nil
	}
	return proto.Clone(s.node).(*corev3.Node)
}

// Requests returns a copy of every recorded request, in arrival order.
func (s *Server) Requests() []RequestRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]RequestRecord, len(s.requests))
	copy(out, s.requests)
	for i := range out {
		out[i].Names = append([]string(nil), s.requests[i].Names...)
	}
	return out
}

// Acks returns a copy of every recorded ACK/NACK, in arrival order.
func (s *Server) Acks() []AckRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []AckRecord
	for _, req := range s.requests {
		if req.Nonce == "" {
			continue
		}
		out = append(out, AckRecord{
			Type:    req.Type,
			Version: req.Version,
			Nonce:   req.Nonce,
			NACK:    req.NACK,
			Error:   req.Error,
		})
	}
	return out
}

// WaitACK blocks until an ACK (not NACK) of typeURL/version is recorded and
// returns it. version is the version the client reports, i.e. the version of
// the response it applied.
func (s *Server) WaitACK(t testing.TB, typeURL xds.TypeURL, version string) AckRecord {
	t.Helper()
	return s.waitRecord(t, "ACK", typeURL, version, false)
}

// WaitNACK blocks until a NACK of typeURL/version is recorded and returns
// it. NOTE: by protocol a NACK reports the LAST ACKED version, not the
// version of the rejected response; correlate the rejection with the
// rejected response via the returned record's Nonce.
func (s *Server) WaitNACK(t testing.TB, typeURL xds.TypeURL, version string) AckRecord {
	t.Helper()
	return s.waitRecord(t, "NACK", typeURL, version, true)
}

func (s *Server) waitRecord(t testing.TB, what string, typeURL xds.TypeURL, version string, nack bool) AckRecord {
	t.Helper()
	deadline := s.deadline()
	for {
		for _, ack := range s.Acks() {
			if ack.Type == string(typeURL) && ack.Version == version && ack.NACK == nack {
				return ack
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("fake: timed out waiting for %s of %s %q; acks so far: %+v",
				what, typeURL, version, s.Acks())
		}
		time.Sleep(waitInterval)
	}
}

// WaitRequestCount blocks until at least n requests have been recorded.
func (s *Server) WaitRequestCount(t testing.TB, n int) {
	t.Helper()
	deadline := s.deadline()
	for len(s.Requests()) < n {
		if time.Now().After(deadline) {
			t.Fatalf("fake: timed out waiting for %d requests; have %d: %+v", n, len(s.Requests()), s.Requests())
		}
		time.Sleep(waitInterval)
	}
}

// WaitStreamCount blocks until at least n streams have served.
func (s *Server) WaitStreamCount(t testing.TB, n int64) {
	t.Helper()
	deadline := s.deadline()
	for s.StreamCount() < n {
		if time.Now().After(deadline) {
			t.Fatalf("fake: timed out waiting for %d streams; have %d", n, s.StreamCount())
		}
		time.Sleep(waitInterval)
	}
}

// deadline bounds the Wait* helpers: the shorter of the fixed wait timeout
// and the test binary's own deadline, when one is exposed. Without the cap
// the binary deadline (10m by default) would silently become the wait limit.
func (s *Server) deadline() time.Time {
	deadline := time.Now().Add(waitTimeout)
	if td, ok := s.t.(interface{ Deadline() (time.Time, bool) }); ok {
		if d, ok := td.Deadline(); ok && d.Before(deadline) {
			deadline = d
		}
	}
	return deadline
}

// StreamAggregatedResources implements the SotW ADS service.
func (s *Server) StreamAggregatedResources(stream discoveryv3.AggregatedDiscoveryService_StreamAggregatedResourcesServer) error {
	s.streams.Add(1)
	s.active.Add(1)
	defer s.active.Add(-1)
	stop := make(chan struct{})
	s.mu.Lock()
	s.activeStop = stop
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		if s.activeStop == stop {
			s.activeStop = nil
		}
		s.mu.Unlock()
	}()

	// Reader goroutine: the handler itself blocks on Recv, so reads run in
	// their own goroutine feeding a channel the main loop selects on.
	type recv struct {
		req *discoveryv3.DiscoveryRequest
		err error
	}
	recvCh := make(chan recv)
	go func() {
		for {
			req, err := stream.Recv()
			select {
			case recvCh <- recv{req: req, err: err}:
			case <-stream.Context().Done():
				return
			}
		}
	}()

	// Writer goroutine: the only goroutine allowed to Send. It consumes the
	// global push channel so pushes queued before this stream arrive here.
	go func() {
		for {
			select {
			case <-stream.Context().Done():
				return
			case resp := <-s.pushCh:
				if d := time.Duration(s.delay.Load()); d > 0 {
					time.Sleep(d)
				}
				if err := stream.Send(resp); err != nil {
					return
				}
			}
		}
	}()

	for {
		select {
		case <-stop:
			return errors.New("fake: stream killed by test")
		case r := <-recvCh:
			if r.err != nil {
				return r.err
			}
			s.record(r.req)
		case <-stream.Context().Done():
			return nil
		}
	}
}

func (s *Server) record(req *discoveryv3.DiscoveryRequest) {
	rec := RequestRecord{
		Type:        req.GetTypeUrl(),
		Version:     req.GetVersionInfo(),
		Nonce:       req.GetResponseNonce(),
		Names:       append([]string(nil), req.GetResourceNames()...),
		NodePresent: req.GetNode() != nil,
	}
	if detail := req.GetErrorDetail(); detail != nil {
		rec.NACK = true
		rec.Error = detail.GetMessage()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = append(s.requests, rec)
	if s.node == nil && req.GetNode() != nil {
		s.node = proto.Clone(req.GetNode()).(*corev3.Node)
	}
}
