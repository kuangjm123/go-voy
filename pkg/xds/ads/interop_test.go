package ads_test

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	clusterv3 "github.com/envoyproxy/go-control-plane/envoy/config/cluster/v3"
	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	routev3 "github.com/envoyproxy/go-control-plane/envoy/config/route/v3"
	discoveryv3 "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	gcptypes "github.com/envoyproxy/go-control-plane/pkg/cache/types"
	gcpcache "github.com/envoyproxy/go-control-plane/pkg/cache/v3"
	gcplog "github.com/envoyproxy/go-control-plane/pkg/log"
	resourcev3 "github.com/envoyproxy/go-control-plane/pkg/resource/v3"
	serverv3 "github.com/envoyproxy/go-control-plane/pkg/server/v3"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"go-voy/pkg/xds"
	"go-voy/pkg/xds/ads"
)

// interopCallbacks records every DiscoveryRequest a real go-control-plane
// server sees, so the test can assert on the exact ACK/NACK wire shape.
// The embedded CallbackFuncs provides every other callback as a no-op.
type interopCallbacks struct {
	serverv3.CallbackFuncs
	mu       sync.Mutex
	requests []*discoveryv3.DiscoveryRequest
}

func (cb *interopCallbacks) OnStreamRequest(_ context.Context, _ int64, req *discoveryv3.DiscoveryRequest) error {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.requests = append(cb.requests, proto.Clone(req).(*discoveryv3.DiscoveryRequest))
	return nil
}

func (cb *interopCallbacks) snapshot() []*discoveryv3.DiscoveryRequest {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return append([]*discoveryv3.DiscoveryRequest(nil), cb.requests...)
}

func serveSotw(t *testing.T, ctx context.Context, lis net.Listener, snapshotCache gcpcache.SnapshotCache, cb *interopCallbacks) *grpc.Server {
	t.Helper()
	srv := grpc.NewServer()
	discoveryv3.RegisterAggregatedDiscoveryServiceServer(srv, serverv3.NewServer(ctx, snapshotCache, cb))
	go func() { _ = srv.Serve(lis) }()
	return srv
}

func relisten(t *testing.T, addr string) net.Listener {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		lis, err := net.Listen("tcp", addr)
		if err == nil {
			return lis
		}
		if time.Now().After(deadline) {
			t.Fatalf("re-listen %s: %v", addr, err)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func setInteropSnapshot(t *testing.T, ctx context.Context, snapshotCache gcpcache.SnapshotCache, nodeID, version string) {
	t.Helper()
	snap, err := gcpcache.NewSnapshot(version, map[resourcev3.Type][]gcptypes.Resource{
		resourcev3.ClusterType: {&clusterv3.Cluster{Name: "backend"}},
		resourcev3.RouteType:   {&routev3.RouteConfiguration{Name: "ai_routes"}},
	})
	if err != nil {
		t.Fatalf("NewSnapshot: %v", err)
	}
	if err := snapshotCache.SetSnapshot(ctx, nodeID, snap); err != nil {
		t.Fatalf("SetSnapshot: %v", err)
	}
}

// Scenario 14 replays the core behaviors against a REAL control plane
// implementation (go-control-plane SnapshotCache + SotW server), the same
// stack the reference aigw-control-plane will use:
//
//   - initial subscriptions are accepted and both required types ACK;
//   - an Apply failure produces a protocol-correct NACK carrying the last
//     ACKed version;
//   - a management server restart makes the client resubscribe with its
//     versions, without ever applying an empty set.
func TestInteropWithGoControlPlane(t *testing.T) {
	ctx := context.Background()
	nodeID := "govoy-node-01"

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := lis.Addr().String()

	snapshotCache := gcpcache.NewSnapshotCache(true, gcpcache.IDHash{}, gcplog.NewDefaultLogger())
	cb1 := &interopCallbacks{}
	grpcSrv := serveSotw(t, ctx, lis, snapshotCache, cb1)

	applier := &recordingApplier{}
	client, err := ads.New(ads.Config{
		Node:    &corev3.Node{Id: nodeID, Cluster: "ai-gateway-prod"},
		Address: addr,
		Subs: []ads.Subscription{
			{TypeURL: xds.ClusterType, Required: true},
			{TypeURL: xds.RouteType, Names: []string{"ai_routes"}, Required: true},
		},
		Applier:  applier,
		Factory:  testFactory,
		Required: []xds.TypeURL{xds.ClusterType, xds.RouteType},
		// Fast backoff so the restart half of the test is quick.
		BackoffBase: 10 * time.Millisecond,
		BackoffMax:  40 * time.Millisecond,
	}, nil)
	if err != nil {
		t.Fatalf("ads.New: %v", err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- client.Run(runCtx) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("ads client Run did not return after cancel")
		}
	}()

	// Phase 1: v1 applies on both types and the client reaches Ready
	// against the real server.
	setInteropSnapshot(t, ctx, snapshotCache, nodeID, "v1")
	waitFor(t, client.Ready, 5*time.Second, "Ready() against the go-control-plane server")
	if snap := findSnapshot(t, client, xds.ClusterType); snap.ACKVersion != "v1" {
		t.Errorf("CDS ACK version = %q, want v1", snap.ACKVersion)
	}
	if snap := findSnapshot(t, client, xds.RouteType); snap.ACKVersion != "v1" {
		t.Errorf("RDS ACK version = %q, want v1", snap.ACKVersion)
	}

	// Phase 2: the coordinator rejects CDS v2; the NACK the real server
	// receives carries the last ACKed version and the failure reason.
	applier.setFail(func(call recordedApply) error {
		if call.typeURL == xds.ClusterType && call.version == "v2" {
			return errors.New("simulated coordinator failure")
		}
		return nil
	})
	setInteropSnapshot(t, ctx, snapshotCache, nodeID, "v2")
	waitFor(t, func() bool {
		for _, req := range cb1.snapshot() {
			if req.GetTypeUrl() != string(xds.ClusterType) || req.GetErrorDetail() == nil {
				continue
			}
			return req.GetVersionInfo() == "v1"
		}
		return false
	}, 5*time.Second, "the NACK on the real server")
	if snap := findSnapshot(t, client, xds.ClusterType); snap.ACKVersion != "v1" {
		t.Errorf("CDS ACK version after NACK = %q, want v1 (rule 2)", snap.ACKVersion)
	}

	// Recovery: with the failure cleared, v3 applies and the storm ends.
	applier.setFail(nil)
	setInteropSnapshot(t, ctx, snapshotCache, nodeID, "v3")
	waitFor(t, func() bool {
		return findSnapshot(t, client, xds.ClusterType).ACKVersion == "v3"
	}, 5*time.Second, "CDS ACK v3 after recovery")

	// Phase 3: management server restart. The client resubscribes with its
	// versions. NOTE: go-control-plane's SotW server re-delivers the full
	// set on a fresh stream even when the version matches -- a new stream
	// starts a new subscription with no returned-resource memory. The
	// client must re-apply idempotently, re-ACK the same version, and above
	// all never see an EMPTY set: last-known-good survives.
	callsBefore := len(applier.snapshot())
	grpcSrv.Stop()

	cb2 := &interopCallbacks{}
	grpcSrv2 := serveSotw(t, ctx, relisten(t, addr), snapshotCache, cb2)
	defer grpcSrv2.Stop()

	waitFor(t, func() bool {
		for _, req := range cb2.snapshot() {
			if req.GetTypeUrl() != string(xds.ClusterType) {
				continue
			}
			// Resubscription: last ACKed version, no nonce, no error.
			return req.GetVersionInfo() == "v3" && req.GetResponseNonce() == "" && req.GetErrorDetail() == nil
		}
		return false
	}, 5*time.Second, "the resubscription on the restarted server")

	// The re-delivered sets re-apply at the same version.
	waitFor(t, func() bool {
		return len(applier.snapshot()) >= callsBefore+2
	}, 5*time.Second, "the re-delivered CDS/RDS sets to be applied")
	for _, call := range applier.snapshot()[callsBefore:] {
		if call.version != "v3" {
			t.Errorf("post-restart apply version = %q, want a v3 re-delivery", call.version)
		}
		if len(call.resources) == 0 {
			t.Fatalf("an empty resource set was applied after the restart: %+v", call)
		}
	}
	if snap := findSnapshot(t, client, xds.ClusterType); snap.ACKVersion != "v3" {
		t.Errorf("CDS ACK version after restart = %q, want v3", snap.ACKVersion)
	}
	if !client.Ready() {
		t.Error("Ready() = false after the management server restart")
	}
}
