package ads_test

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	discoveryv3 "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/stats"
	"go-voy/pkg/xds"
	"go-voy/pkg/xds/ads"
)

type stubDeltaServer struct {
	discoveryv3.UnimplementedAggregatedDiscoveryServiceServer
	mu       sync.Mutex
	handler  func(stream discoveryv3.AggregatedDiscoveryService_DeltaAggregatedResourcesServer, connIdx int) error
	connCnt  int
}

func (s *stubDeltaServer) DeltaAggregatedResources(stream discoveryv3.AggregatedDiscoveryService_DeltaAggregatedResourcesServer) error {
	s.mu.Lock()
	s.connCnt++
	idx := s.connCnt
	h := s.handler
	s.mu.Unlock()
	return h(stream, idx)
}

func makeWireRes(t *testing.T, res *aigwv1.Resource) *discoveryv3.Resource {
	t.Helper()
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(res)
	if err != nil {
		t.Fatalf("marshal resource: %v", err)
	}
	return &discoveryv3.Resource{
		Name:    res.GetKey(),
		Version: xds.VersionHash(raw),
		Resource: &anypb.Any{
			TypeUrl: string(xds.ResourceType),
			Value:   raw,
		},
	}
}

type recordingApplier struct {
	mu      sync.Mutex
	updates []ads.DeltaResource
	removed []string
	fn      func(updates []ads.DeltaResource, removed []string) []xds.Diagnostic
}

func (r *recordingApplier) ApplyDelta(_ string, updates []ads.DeltaResource, removed []string) []xds.Diagnostic {
	r.mu.Lock()
	r.updates = append(r.updates, updates...)
	r.removed = append(r.removed, removed...)
	fn := r.fn
	r.mu.Unlock()
	if fn != nil {
		return fn(updates, removed)
	}
	return nil
}

func TestDeltaClientSyncErrorIsolationAndReconnectVersions(t *testing.T) {
	goodRes := makeWireRes(t, &aigwv1.Resource{
		Key: "cluster/good",
		Kind: &aigwv1.Resource_Cluster{Cluster: &aigwv1.ClusterResource{
			Name:          "good",
			DiscoveryType: "STATIC",
		}},
	})
	badRes := makeWireRes(t, &aigwv1.Resource{
		Key: "cluster/bad",
		Kind: &aigwv1.Resource_Cluster{Cluster: &aigwv1.ClusterResource{
			Name:          "bad",
			DiscoveryType: "STATIC",
		}},
	})

	reconnectedCh := make(chan map[string]string, 1)
	nackCh := make(chan *discoveryv3.DeltaDiscoveryRequest, 1)

	stub := &stubDeltaServer{
		handler: func(stream discoveryv3.AggregatedDiscoveryService_DeltaAggregatedResourcesServer, connIdx int) error {
			req, err := stream.Recv()
			if err != nil {
				return err
			}
			if connIdx == 1 {
				// Push 1 good + 1 bad resource -> client isolates bad, keeps good in known_resources, sends JSON NACK.
				if err := stream.Send(&discoveryv3.DeltaDiscoveryResponse{
					SystemVersionInfo: "v1",
					TypeUrl:           string(xds.ResourceType),
					Nonce:             "n-1",
					Resources:         []*discoveryv3.Resource{goodRes, badRes},
				}); err != nil {
					return err
				}
				nackReq, err := stream.Recv()
				if err != nil {
					return err
				}
				nackCh <- nackReq
				// Simulate GOAWAY / server close to force fast reconnect.
				return status.Error(codes.Canceled, "transport is closing")
			}

			// Reconnect: record initial_resource_versions and push warning-only empty frame to mark Ready.
			reconnectedCh <- req.GetInitialResourceVersions()
			if err := stream.Send(&discoveryv3.DeltaDiscoveryResponse{
				SystemVersionInfo: "v2",
				TypeUrl:           string(xds.ResourceType),
				Nonce:             "n-2",
			}); err != nil {
				return err
			}
			_, _ = stream.Recv()
			<-stream.Context().Done()
			return stream.Context().Err()
		},
	}

	lis := bufconn.Listen(1024 * 1024)
	grpcSrv := grpc.NewServer()
	discoveryv3.RegisterAggregatedDiscoveryServiceServer(grpcSrv, stub)
	go func() { _ = grpcSrv.Serve(lis) }()
	defer func() {
		grpcSrv.Stop()
		_ = lis.Close()
	}()

	applier := &recordingApplier{
		fn: func(updates []ads.DeltaResource, _ []string) []xds.Diagnostic {
			var diags []xds.Diagnostic
			for _, u := range updates {
				if u.Name == "cluster/bad" {
					diags = append(diags, xds.Diagnostic{Key: u.Name, Error: "rejected by validator"})
				}
			}
			return diags
		},
	}

	reg := stats.NewRegistry()
	client, err := ads.New(ads.Config{
		Node:        &corev3.Node{Id: "dp-1", Cluster: "gw"},
		Address:     "127.0.0.1:18000",
		Creds:       insecure.NewCredentials(),
		DialOptions: []grpc.DialOption{grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) })},
		Applier:     applier,
		BackoffBase: 10 * time.Millisecond,
		BackoffMax:  100 * time.Millisecond,
	}, reg)
	if err != nil {
		t.Fatalf("ads.New: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() { _ = client.Run(ctx) }()

	select {
	case nack := <-nackCh:
		if nack.GetResponseNonce() != "n-1" || nack.GetErrorDetail() == nil {
			t.Fatalf("expected structured NACK for n-1, got %+v", nack)
		}
		diags := xds.ParseDiagnostics(nack.GetErrorDetail().GetMessage())
		if len(diags) != 1 || diags[0].Key != "cluster/bad" || diags[0].Error == "" {
			t.Fatalf("unexpected diagnostics: %+v", diags)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for NACK")
	}

	select {
	case initVers := <-reconnectedCh:
		if initVers["cluster/good"] != goodRes.GetVersion() {
			t.Fatalf("expected good resource version %q in reconnect initial_resource_versions, got %+v", goodRes.GetVersion(), initVers)
		}
		if _, hasBad := initVers["cluster/bad"]; hasBad {
			t.Fatalf("rejected resource cluster/bad must NOT appear in initial_resource_versions: %+v", initVers)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for reconnect")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if client.Ready() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !client.Ready() {
		t.Fatal("expected client to become Ready after clean frame")
	}
}
