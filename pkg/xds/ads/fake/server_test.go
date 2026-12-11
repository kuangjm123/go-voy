package fake_test

import (
	"context"
	"testing"
	"time"

	clusterv3 "github.com/envoyproxy/go-control-plane/envoy/config/cluster/v3"
	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	routev3 "github.com/envoyproxy/go-control-plane/envoy/config/route/v3"
	discoveryv3 "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"go-voy/pkg/xds"
	"go-voy/pkg/xds/ads/fake"
)

func testNode() *corev3.Node {
	return &corev3.Node{Id: "govoy-node-01", Cluster: "ai-gateway-prod"}
}

func testCluster(name string) proto.Message {
	return &clusterv3.Cluster{Name: name}
}

func openStream(t *testing.T, ctx context.Context, conn *grpc.ClientConn) discoveryv3.AggregatedDiscoveryService_StreamAggregatedResourcesClient {
	t.Helper()
	client := discoveryv3.NewAggregatedDiscoveryServiceClient(conn)
	stream, err := client.StreamAggregatedResources(ctx)
	if err != nil {
		t.Fatalf("StreamAggregatedResources: %v", err)
	}
	return stream
}

func mustAny(t *testing.T, msg proto.Message) *anypb.Any {
	t.Helper()
	anyMsg, err := anypb.New(msg)
	if err != nil {
		t.Fatalf("anypb.New(%T): %v", msg, err)
	}
	return anyMsg
}

// The happy path the ADS client will replay: subscribe, receive a full-set
// response, echo version and nonce back as an ACK.
func TestPushACKRoundtrip(t *testing.T) {
	ctx := context.Background()
	srv := fake.New(t)
	conn, err := srv.ClientConn(ctx)
	if err != nil {
		t.Fatalf("ClientConn: %v", err)
	}
	defer conn.Close()
	stream := openStream(t, ctx, conn)

	if err := stream.Send(&discoveryv3.DiscoveryRequest{
		Node:    testNode(),
		TypeUrl: string(xds.ClusterType),
	}); err != nil {
		t.Fatalf("send subscription: %v", err)
	}
	srv.WaitRequestCount(t, 1)

	if node := srv.Node(); node == nil || node.Id != "govoy-node-01" {
		t.Fatalf("Node() = %+v, want id govoy-node-01", node)
	}

	srv.Push(xds.ClusterType, "v1", testCluster("backend"))

	resp, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv: %v", err)
	}
	if resp.GetTypeUrl() != string(xds.ClusterType) {
		t.Errorf("TypeUrl = %q, want %q", resp.GetTypeUrl(), xds.ClusterType)
	}
	if resp.GetVersionInfo() != "v1" {
		t.Errorf("VersionInfo = %q, want v1", resp.GetVersionInfo())
	}
	if resp.GetNonce() != "n1" {
		t.Errorf("Nonce = %q, want deterministic n1", resp.GetNonce())
	}
	if len(resp.GetResources()) != 1 || resp.GetResources()[0].GetTypeUrl() != string(xds.ClusterType) {
		t.Fatalf("Resources = %+v, want one Any of cluster type", resp.GetResources())
	}

	if err := stream.Send(&discoveryv3.DiscoveryRequest{
		TypeUrl:       resp.GetTypeUrl(),
		VersionInfo:   resp.GetVersionInfo(),
		ResponseNonce: resp.GetNonce(),
	}); err != nil {
		t.Fatalf("send ACK: %v", err)
	}
	srv.WaitACK(t, xds.ClusterType, "v1")

	acks := srv.Acks()
	if len(acks) != 1 || acks[0].NACK {
		t.Fatalf("Acks() = %+v, want a single ACK", acks)
	}
	if acks[0].Nonce != "n1" {
		t.Errorf("ack nonce = %q, want n1", acks[0].Nonce)
	}
}

// A NACK is recorded with its error message and must not be confused with an
// ACK by the Wait helpers.
func TestNACKRecorded(t *testing.T) {
	ctx := context.Background()
	srv := fake.New(t)
	conn, err := srv.ClientConn(ctx)
	if err != nil {
		t.Fatalf("ClientConn: %v", err)
	}
	defer conn.Close()
	stream := openStream(t, ctx, conn)

	if err := stream.Send(&discoveryv3.DiscoveryRequest{Node: testNode(), TypeUrl: string(xds.ClusterType)}); err != nil {
		t.Fatalf("send subscription: %v", err)
	}
	srv.WaitRequestCount(t, 1)
	nonce := srv.Push(xds.ClusterType, "v1", testCluster("backend"))

	resp, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv: %v", err)
	}
	if resp.GetNonce() != nonce {
		t.Fatalf("response nonce = %q, want pushed %q", resp.GetNonce(), nonce)
	}

	// NACK: version stays at the last ACKed version (empty here, nothing
	// was ACKed yet), nonce points at the rejected response, error carries
	// the reason.
	if err := stream.Send(&discoveryv3.DiscoveryRequest{
		TypeUrl:       resp.GetTypeUrl(),
		VersionInfo:   "",
		ResponseNonce: resp.GetNonce(),
		ErrorDetail:   &statuspb.Status{Code: 3, Message: "duplicate name"},
	}); err != nil {
		t.Fatalf("send NACK: %v", err)
	}

	// A NACK reports the last ACKed version, so the match key is "" here,
	// not the rejected response's "v1".
	ack := srv.WaitNACK(t, xds.ClusterType, "")
	if !ack.NACK {
		t.Errorf("NACK = false, want true")
	}
	if ack.Version != "" {
		t.Errorf("NACK version = %q, want empty (last ACKed)", ack.Version)
	}
	if ack.Nonce != nonce {
		t.Errorf("NACK nonce = %q, want rejected response %q", ack.Nonce, nonce)
	}
	if ack.Error != "duplicate name" {
		t.Errorf("NACK error = %q, want duplicate name", ack.Error)
	}

	acks := srv.Acks()
	if len(acks) != 1 {
		t.Fatalf("Acks() = %+v, want one record", acks)
	}
}

// KillStream terminates the live RPC; a new stream on the same connection
// serves later pushes. This is the reconnect backbone of the client tests.
func TestKillStreamAndReconnect(t *testing.T) {
	ctx := context.Background()
	srv := fake.New(t)
	conn, err := srv.ClientConn(ctx)
	if err != nil {
		t.Fatalf("ClientConn: %v", err)
	}
	defer conn.Close()
	stream := openStream(t, ctx, conn)

	if err := stream.Send(&discoveryv3.DiscoveryRequest{Node: testNode(), TypeUrl: string(xds.ClusterType)}); err != nil {
		t.Fatalf("send subscription: %v", err)
	}
	srv.WaitRequestCount(t, 1)
	srv.Push(xds.ClusterType, "v1", testCluster("backend"))
	if _, err := stream.Recv(); err != nil {
		t.Fatalf("Recv v1: %v", err)
	}

	srv.KillStream()
	if _, err := stream.Recv(); err == nil {
		t.Fatal("Recv after KillStream = nil error, want stream failure")
	}

	stream2 := openStream(t, ctx, conn)
	srv.WaitStreamCount(t, 2)
	if err := stream2.Send(&discoveryv3.DiscoveryRequest{Node: testNode(), TypeUrl: string(xds.ClusterType)}); err != nil {
		t.Fatalf("resubscribe: %v", err)
	}
	srv.WaitRequestCount(t, 2)

	srv.Push(xds.ClusterType, "v2", testCluster("backend"))
	resp, err := stream2.Recv()
	if err != nil {
		t.Fatalf("Recv on new stream: %v", err)
	}
	if resp.GetVersionInfo() != "v2" {
		t.Errorf("VersionInfo = %q, want v2", resp.GetVersionInfo())
	}
	if err := stream2.Send(&discoveryv3.DiscoveryRequest{
		TypeUrl:       resp.GetTypeUrl(),
		VersionInfo:   resp.GetVersionInfo(),
		ResponseNonce: resp.GetNonce(),
	}); err != nil {
		t.Fatalf("send ACK: %v", err)
	}
	srv.WaitACK(t, xds.ClusterType, "v2")
}

// PushRaw exists to script protocol violations: an Any whose type URL does
// not match the response's type URL is how NACK-on-mismatch is tested.
func TestPushRawMismatchedTypeURL(t *testing.T) {
	ctx := context.Background()
	srv := fake.New(t)
	conn, err := srv.ClientConn(ctx)
	if err != nil {
		t.Fatalf("ClientConn: %v", err)
	}
	defer conn.Close()
	stream := openStream(t, ctx, conn)

	if err := stream.Send(&discoveryv3.DiscoveryRequest{Node: testNode(), TypeUrl: string(xds.ClusterType)}); err != nil {
		t.Fatalf("send subscription: %v", err)
	}
	srv.WaitRequestCount(t, 1)

	route := mustAny(t, &routev3.RouteConfiguration{Name: "ai_routes"})
	srv.PushRaw(xds.ClusterType, "v1", route)

	resp, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv: %v", err)
	}
	if resp.GetTypeUrl() != string(xds.ClusterType) {
		t.Fatalf("TypeUrl = %q, want %q", resp.GetTypeUrl(), xds.ClusterType)
	}
	if resp.GetResources()[0].GetTypeUrl() == resp.GetTypeUrl() {
		t.Fatal("Any type URL matches the response type URL; test needs a mismatch")
	}
}

// Pushes queued before any stream exists are delivered FIFO to the first
// stream that connects, so tests never race the dial.
func TestPushBeforeStreamIsQueued(t *testing.T) {
	ctx := context.Background()
	srv := fake.New(t)
	srv.Push(xds.ClusterType, "v1", testCluster("early"))

	conn, err := srv.ClientConn(ctx)
	if err != nil {
		t.Fatalf("ClientConn: %v", err)
	}
	defer conn.Close()
	stream := openStream(t, ctx, conn)
	if err := stream.Send(&discoveryv3.DiscoveryRequest{Node: testNode(), TypeUrl: string(xds.ClusterType)}); err != nil {
		t.Fatalf("send subscription: %v", err)
	}

	resp, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv: %v", err)
	}
	if resp.GetVersionInfo() != "v1" {
		t.Errorf("VersionInfo = %q, want the queued v1", resp.GetVersionInfo())
	}
}

// SetPushDelay widens the race window for backpressure tests.
func TestSetPushDelay(t *testing.T) {
	ctx := context.Background()
	srv := fake.New(t)
	conn, err := srv.ClientConn(ctx)
	if err != nil {
		t.Fatalf("ClientConn: %v", err)
	}
	defer conn.Close()
	stream := openStream(t, ctx, conn)

	if err := stream.Send(&discoveryv3.DiscoveryRequest{Node: testNode(), TypeUrl: string(xds.ClusterType)}); err != nil {
		t.Fatalf("send subscription: %v", err)
	}
	srv.WaitRequestCount(t, 1)

	srv.SetPushDelay(50 * time.Millisecond)
	defer srv.SetPushDelay(0)
	srv.Push(xds.ClusterType, "v1", testCluster("backend"))

	start := time.Now()
	if _, err := stream.Recv(); err != nil {
		t.Fatalf("Recv: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 45*time.Millisecond {
		t.Errorf("Recv returned after %s, want >= 50ms push delay", elapsed)
	}
}
