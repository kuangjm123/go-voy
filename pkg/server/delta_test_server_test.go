package server_test

import (
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	discoveryv3 "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/xds"
)

type deltaTestServer struct {
	discoveryv3.UnimplementedAggregatedDiscoveryServiceServer

	lis     *bufconn.Listener
	grpcSrv *grpc.Server

	mu              sync.Mutex
	streamCount     int
	initialVersions []map[string]string
	activeCh        chan *discoveryv3.DeltaDiscoveryResponse
	killCh          chan struct{}
	acks            map[string]bool
	nacks           map[string][]xds.Diagnostic
	nonceSeq        atomic.Uint64
}

func newDeltaTestServer(t *testing.T) *deltaTestServer {
	t.Helper()
	lis := bufconn.Listen(2 * 1024 * 1024)
	s := &deltaTestServer{
		lis:     lis,
		grpcSrv: grpc.NewServer(),
		acks:    make(map[string]bool),
		nacks:   make(map[string][]xds.Diagnostic),
	}
	discoveryv3.RegisterAggregatedDiscoveryServiceServer(s.grpcSrv, s)
	go func() { _ = s.grpcSrv.Serve(lis) }()
	t.Cleanup(func() {
		s.grpcSrv.Stop()
		_ = lis.Close()
	})
	return s
}

func (s *deltaTestServer) Dialer() func(context.Context, string) (net.Conn, error) {
	return func(ctx context.Context, _ string) (net.Conn, error) {
		return s.lis.DialContext(ctx)
	}
}

func (s *deltaTestServer) DeltaAggregatedResources(stream discoveryv3.AggregatedDiscoveryService_DeltaAggregatedResourcesServer) error {
	req, err := stream.Recv()
	if err != nil {
		return err
	}
	initVers := make(map[string]string, len(req.GetInitialResourceVersions()))
	for k, v := range req.GetInitialResourceVersions() {
		initVers[k] = v
	}

	pushCh := make(chan *discoveryv3.DeltaDiscoveryResponse, 32)
	killCh := make(chan struct{})

	s.mu.Lock()
	s.streamCount++
	s.initialVersions = append(s.initialVersions, initVers)
	s.activeCh = pushCh
	s.killCh = killCh
	s.mu.Unlock()

	errCh := make(chan error, 1)
	go func() {
		for {
			r, err := stream.Recv()
			if err != nil {
				errCh <- err
				return
			}
			nonce := r.GetResponseNonce()
			if nonce == "" {
				continue
			}
			s.mu.Lock()
			if r.GetErrorDetail() != nil {
				diags := xds.ParseDiagnostics(r.GetErrorDetail().GetMessage())
				if xds.HasDiagnosticErrors(diags) {
					s.nacks[nonce] = diags
				} else {
					s.acks[nonce] = true
				}
			} else {
				s.acks[nonce] = true
			}
			s.mu.Unlock()
		}
	}()

	for {
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case err := <-errCh:
			return err
		case <-killCh:
			return status.Error(codes.Canceled, "transport is closing")
		case resp := <-pushCh:
			if err := stream.Send(resp); err != nil {
				return err
			}
		}
	}
}

func (s *deltaTestServer) WaitStreamCount(t *testing.T, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		cnt := s.streamCount
		s.mu.Unlock()
		if cnt >= n {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d delta streams", n)
}

func (s *deltaTestServer) InitialVersions(streamIdx int) map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if streamIdx < 0 || streamIdx >= len(s.initialVersions) {
		return nil
	}
	out := make(map[string]string, len(s.initialVersions[streamIdx]))
	for k, v := range s.initialVersions[streamIdx] {
		out[k] = v
	}
	return out
}

func (s *deltaTestServer) Push(t *testing.T, updates []*aigwv1.Resource, removed []string) string {
	t.Helper()
	wire := make([]*discoveryv3.Resource, 0, len(updates))
	for _, r := range updates {
		raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(r)
		if err != nil {
			t.Fatalf("marshal resource %q: %v", r.GetKey(), err)
		}
		wire = append(wire, &discoveryv3.Resource{
			Name:    r.GetKey(),
			Version: xds.VersionHash(raw),
			Resource: &anypb.Any{
				TypeUrl: string(xds.ResourceType),
				Value:   raw,
			},
		})
	}
	nonce := fmt.Sprintf("n-%d", s.nonceSeq.Add(1))
	resp := &discoveryv3.DeltaDiscoveryResponse{
		SystemVersionInfo: "sys-" + nonce,
		TypeUrl:           string(xds.ResourceType),
		Nonce:             nonce,
		Resources:         wire,
		RemovedResources:  removed,
	}
	s.mu.Lock()
	ch := s.activeCh
	s.mu.Unlock()
	if ch == nil {
		t.Fatal("no active delta stream to push to")
	}
	ch <- resp
	return nonce
}

func (s *deltaTestServer) WaitACK(t *testing.T, nonce string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		ok := s.acks[nonce]
		nack := s.nacks[nonce]
		s.mu.Unlock()
		if ok {
			return
		}
		if len(nack) > 0 {
			t.Fatalf("expected ACK for %s, got NACK: %+v", nonce, nack)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for ACK %s", nonce)
}

func (s *deltaTestServer) WaitNACK(t *testing.T, nonce string) []xds.Diagnostic {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		diags := s.nacks[nonce]
		s.mu.Unlock()
		if len(diags) > 0 {
			return diags
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for NACK %s", nonce)
	return nil
}

func (s *deltaTestServer) KillStream() {
	s.mu.Lock()
	ch := s.killCh
	s.killCh = nil
	s.mu.Unlock()
	if ch != nil {
		close(ch)
	}
}
