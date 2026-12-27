package ads_test

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	clusterv3 "github.com/envoyproxy/go-control-plane/envoy/config/cluster/v3"
	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	routev3 "github.com/envoyproxy/go-control-plane/envoy/config/route/v3"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"go-voy/pkg/stats"
	"go-voy/pkg/xds"
	"go-voy/pkg/xds/ads"
	"go-voy/pkg/xds/ads/fake"
)

// recordedApply is one Applier call as seen by the test.
type recordedApply struct {
	typeURL   xds.TypeURL
	version   string
	resources []ads.Resource
}

// recordingApplier stands in for the coordinator. Its mutex provides the
// happens-before edge the assertions rely on.
type recordingApplier struct {
	mu    sync.Mutex
	calls []recordedApply
	fail  func(recordedApply) error
}

func (a *recordingApplier) Apply(typeURL xds.TypeURL, version string, resources []ads.Resource) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	call := recordedApply{
		typeURL:   typeURL,
		version:   version,
		resources: append([]ads.Resource(nil), resources...),
	}
	a.calls = append(a.calls, call)
	if a.fail != nil {
		return a.fail(call)
	}
	return nil
}

// setFail installs a per-call failure under the same mutex Apply holds, so
// the swap cannot race an in-flight call.
func (a *recordingApplier) setFail(fail func(recordedApply) error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.fail = fail
}

func (a *recordingApplier) snapshot() []recordedApply {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]recordedApply(nil), a.calls...)
}

// testFactory registers exactly the two types the M1 client subscribes to.
func testFactory(typeURL xds.TypeURL) proto.Message {
	switch typeURL {
	case xds.ClusterType:
		return &clusterv3.Cluster{}
	case xds.RouteType:
		return &routev3.RouteConfiguration{}
	}
	return nil
}

// startClient wires a real ads.Client against the bufconn fake and
// registers cleanup: cancel, then require Run to return.
func startClient(t *testing.T, applier ads.Applier) (*fake.Server, *ads.Client, func()) {
	t.Helper()
	return startClientCfg(t, applier, nil, nil)
}

// startClientCfg is startClient with per-test tweaks: a metrics registry,
// backoff, inbox size or fetch timeout. The returned stop is idempotent and
// also registered with t.Cleanup.
func startClientCfg(t *testing.T, applier ads.Applier, registry *stats.Registry, mutate func(*ads.Config)) (*fake.Server, *ads.Client, func()) {
	t.Helper()
	srv := fake.New(t)
	cfg := ads.Config{
		Node:    &corev3.Node{Id: "govoy-node-01", Cluster: "ai-gateway-prod"},
		Address: "passthrough:///bufnet",
		DialOptions: []grpc.DialOption{
			grpc.WithContextDialer(srv.Dialer()),
		},
		Subs: []ads.Subscription{
			{TypeURL: xds.ClusterType, Required: true},
			{TypeURL: xds.RouteType, Names: []string{"ai_routes"}, Required: true},
		},
		Applier:  applier,
		Factory:  testFactory,
		Required: []xds.TypeURL{xds.ClusterType, xds.RouteType},
		// Fast backoff: a failure inside one test must not stall the run.
		BackoffBase: 10 * time.Millisecond,
		BackoffMax:  40 * time.Millisecond,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	client, err := ads.New(cfg, registry)
	if err != nil {
		t.Fatalf("ads.New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- client.Run(ctx) }()
	var stopOnce sync.Once
	stop := func() {
		stopOnce.Do(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Error("ads client Run did not return after cancel")
			}
		})
	}
	t.Cleanup(stop)
	return srv, client, stop
}

// Scenario 1: one request per subscribed type on a fresh stream, all with
// the node, empty version_info and empty response_nonce; wildcard types
// subscribe with no resource names, RDS with its route name.
func TestInitialSubscriptionShape(t *testing.T) {
	applier := &recordingApplier{}
	srv, _, _ := startClient(t, applier)
	srv.WaitRequestCount(t, 2)

	reqs := srv.Requests()
	if len(reqs) != 2 {
		t.Fatalf("Requests() = %d, want 2: %+v", len(reqs), reqs)
	}

	cds, rds := reqs[0], reqs[1]
	if cds.Type != string(xds.ClusterType) || cds.Version != "" || cds.Nonce != "" || len(cds.Names) != 0 {
		t.Errorf("CDS subscription = %+v, want wildcard with empty version/nonce", cds)
	}
	if !cds.NodePresent {
		t.Error("CDS subscription is missing the node")
	}
	if rds.Type != string(xds.RouteType) || rds.Version != "" || rds.Nonce != "" || !rds.NodePresent {
		t.Errorf("RDS subscription = %+v, want node with empty version/nonce", rds)
	}
	if len(rds.Names) != 1 || rds.Names[0] != "ai_routes" {
		t.Errorf("RDS subscription names = %v, want [ai_routes]", rds.Names)
	}

	// Nothing may reach the Applier before a response arrives.
	if calls := applier.snapshot(); len(calls) != 0 {
		t.Errorf("applier called before any push: %+v", calls)
	}
}

// Scenario 2: the ACK echoes the response's version and nonce exactly, and
// it is only sent after the Applier accepted the decoded set.
func TestACKEchoesVersionAndNonce(t *testing.T) {
	applier := &recordingApplier{}
	srv, _, _ := startClient(t, applier)
	srv.WaitRequestCount(t, 2)

	nonce := srv.Push(xds.ClusterType, "v7", &clusterv3.Cluster{Name: "backend"})

	ack := srv.WaitACK(t, xds.ClusterType, "v7")
	if ack.NACK {
		t.Fatalf("client NACKed a valid push: %+v", ack)
	}
	if ack.Nonce != nonce {
		t.Errorf("ACK nonce = %q, want the pushed nonce %q", ack.Nonce, nonce)
	}

	// The ACK request itself: version and nonce of the response, wildcard
	// names per the subscription.
	reqs := srv.Requests()
	last := reqs[len(reqs)-1]
	if last.Type != string(xds.ClusterType) || last.Version != "v7" || last.Nonce != nonce || last.NACK || len(last.Names) != 0 {
		t.Errorf("ACK request = %+v, want CDS v7 nonce=%s wildcard", last, nonce)
	}

	// The ACK vouched for a decoded set, not for raw bytes.
	calls := applier.snapshot()
	if len(calls) != 1 {
		t.Fatalf("applier calls = %d, want 1: %+v", len(calls), calls)
	}
	call := calls[0]
	if call.typeURL != xds.ClusterType || call.version != "v7" {
		t.Errorf("apply = %s %q, want CDS v7", call.typeURL, call.version)
	}
	if len(call.resources) != 1 {
		t.Fatalf("applied resources = %d, want 1", len(call.resources))
	}
	res := call.resources[0]
	if res.Name != "backend" {
		t.Errorf("resource name = %q, want backend", res.Name)
	}
	if _, ok := res.Message.(*clusterv3.Cluster); !ok {
		t.Errorf("resource message = %T, want *clusterv3.Cluster", res.Message)
	}
	if res.Raw == nil || res.Raw.GetTypeUrl() != string(xds.ClusterType) {
		t.Errorf("resource raw Any = %+v, want the original cluster Any", res.Raw)
	}
}

func mustAny(t *testing.T, msg proto.Message) *anypb.Any {
	t.Helper()
	anyMsg, err := anypb.New(msg)
	if err != nil {
		t.Fatalf("anypb.New(%T): %v", msg, err)
	}
	return anyMsg
}

// Scenario 3: a wire-invalid response (Any type URL does not match the
// response type URL) is NACKed with the LAST ACKED version, and the active
// configuration is untouched; the client recovers on the next good push.
func TestNACKKeepsLastACKVersion(t *testing.T) {
	applier := &recordingApplier{}
	srv, _, _ := startClient(t, applier)
	srv.WaitRequestCount(t, 2)

	srv.Push(xds.ClusterType, "v1", &clusterv3.Cluster{Name: "backend"})
	srv.WaitACK(t, xds.ClusterType, "v1")

	nonce := srv.PushRaw(xds.ClusterType, "v2",
		mustAny(t, &routev3.RouteConfiguration{Name: "not-a-cluster"}))

	nack := srv.WaitNACK(t, xds.ClusterType, "v1")
	if nack.Nonce != nonce {
		t.Errorf("NACK nonce = %q, want the rejected response's %q", nack.Nonce, nonce)
	}
	if !strings.Contains(nack.Error, "does not match") {
		t.Errorf("NACK error = %q, want a type URL mismatch reason", nack.Error)
	}

	// Rule 2 in action: the rejected version never became the reported one,
	// and the applier never saw the bad set.
	calls := applier.snapshot()
	if len(calls) != 1 || calls[0].version != "v1" {
		t.Fatalf("applier calls = %+v, want only the v1 set", calls)
	}

	// Recovery: the next good push is applied and ACKed.
	srv.Push(xds.ClusterType, "v3", &clusterv3.Cluster{Name: "backend"})
	srv.WaitACK(t, xds.ClusterType, "v3")
	if calls := applier.snapshot(); len(calls) != 2 || calls[1].version != "v3" {
		t.Fatalf("applier calls after recovery = %+v, want v1 then v3", calls)
	}
}

// Scenario 4: an Apply failure is a NACK, not a crash; the sanitized reason
// stays short and single-line; a good push afterwards still lands.
func TestApplyErrorIsNACKNotCrash(t *testing.T) {
	applier := &recordingApplier{}
	srv, _, _ := startClient(t, applier)
	srv.WaitRequestCount(t, 2)

	srv.Push(xds.ClusterType, "v1", &clusterv3.Cluster{Name: "backend"})
	srv.WaitACK(t, xds.ClusterType, "v1")

	long := strings.Repeat("boom ", 100) + "\nsecond line"
	applier.setFail(func(call recordedApply) error {
		if call.version == "v2" {
			return errors.New(long)
		}
		return nil
	})
	nonce := srv.Push(xds.ClusterType, "v2", &clusterv3.Cluster{Name: "backend"})

	nack := srv.WaitNACK(t, xds.ClusterType, "v1")
	if nack.Nonce != nonce {
		t.Errorf("NACK nonce = %q, want %q", nack.Nonce, nonce)
	}
	if !strings.HasPrefix(nack.Error, "boom") {
		t.Errorf("NACK error = %q, want it to start with the cause", nack.Error)
	}
	if strings.Contains(nack.Error, "\n") || len(nack.Error) > 200 {
		t.Errorf("NACK error is not sanitized (len=%d): %q", len(nack.Error), nack.Error)
	}

	// The applier DID see v2 (it decided to reject it); the reported version
	// stayed at v1.
	calls := applier.snapshot()
	if len(calls) != 2 || calls[1].version != "v2" {
		t.Fatalf("applier calls = %+v, want v1 and the rejected v2", calls)
	}

	// The stream is still alive: v3 applies and ACKs.
	applier.setFail(nil)
	srv.Push(xds.ClusterType, "v3", &clusterv3.Cluster{Name: "backend"})
	srv.WaitACK(t, xds.ClusterType, "v3")
}

// Scenario 5: two resources with the same name never reach the Applier;
// the client NACKs at the protocol layer.
func TestDuplicateResourceNamesNACK(t *testing.T) {
	applier := &recordingApplier{}
	srv, _, _ := startClient(t, applier)
	srv.WaitRequestCount(t, 2)

	srv.Push(xds.ClusterType, "v1", &clusterv3.Cluster{Name: "backend"})
	srv.WaitACK(t, xds.ClusterType, "v1")

	srv.Push(xds.ClusterType, "v4",
		&clusterv3.Cluster{Name: "dup"},
		&clusterv3.Cluster{Name: "dup"})

	nack := srv.WaitNACK(t, xds.ClusterType, "v1")
	if !strings.Contains(nack.Error, `duplicate resource name "dup"`) {
		t.Errorf("NACK error = %q, want a duplicate name reason", nack.Error)
	}
	if calls := applier.snapshot(); len(calls) != 1 {
		t.Fatalf("applier calls = %+v, want only v1; the duplicate set must not be applied", calls)
	}
}

// Scenario 6: after a stream failure the client resubscribes with the last
// ACKed version, never reuses the old nonce, and does NOT "resync" by
// applying an empty set: last-known-good stays in force.
func TestReconnectKeepsVersionDropsNonce(t *testing.T) {
	applier := &recordingApplier{}
	srv, _, _ := startClient(t, applier)
	srv.WaitRequestCount(t, 2)

	srv.Push(xds.ClusterType, "v1", &clusterv3.Cluster{Name: "backend"})
	srv.WaitACK(t, xds.ClusterType, "v1")

	srv.KillStream()
	srv.WaitStreamCount(t, 2)
	// Both types resubscribe on the new stream: 2 initial + 1 ACK + 2 more.
	srv.WaitRequestCount(t, 5)

	// A resubscription carries the last ACKed version and NO nonce. Initial
	// subscriptions have an empty version, ACKs/NACKs carry a nonce; only
	// the reconnect request matches "version set, nonce empty".
	var resubs []fake.RequestRecord
	for _, req := range srv.Requests() {
		if req.Type != string(xds.ClusterType) || req.Nonce != "" || req.Version == "" {
			continue
		}
		resubs = append(resubs, req)
	}
	if len(resubs) != 1 {
		t.Fatalf("CDS resubscriptions = %d, want exactly 1: %+v", len(resubs), resubs)
	}
	if resubs[0].Version != "v1" {
		t.Errorf("reconnect version = %q, want the last ACKed v1", resubs[0].Version)
	}
	if resubs[0].NACK {
		t.Errorf("reconnect request is a NACK: %+v", resubs[0])
	}

	// No empty-set resync: the applier hears nothing until the next push.
	time.Sleep(150 * time.Millisecond)
	if calls := applier.snapshot(); len(calls) != 1 {
		t.Fatalf("applier calls = %d after reconnect, want 1 (no empty-set resync): %+v",
			len(calls), calls)
	}

	// Wait for the killed handler to be fully gone, then the new stream
	// still works end to end.
	srv.WaitActiveStreams(t, 1)
	srv.Push(xds.ClusterType, "v2", &clusterv3.Cluster{Name: "backend"})
	srv.WaitACK(t, xds.ClusterType, "v2")
}

// Scenario 7: reconnect backoff grows per attempt and caps at BackoffMax,
// with jitter keeping every attempt inside ±10% of its nominal delay.
func TestBackoffGrowsAndCaps(t *testing.T) {
	applier := &recordingApplier{}
	srv, _, _ := startClientCfg(t, applier, nil, func(cfg *ads.Config) {
		cfg.BackoffBase = 100 * time.Millisecond
		cfg.BackoffMax = 400 * time.Millisecond
	})
	srv.WaitRequestCount(t, 2)

	killAndWait := func(wantStreams int64) time.Duration {
		start := time.Now()
		srv.KillStream()
		srv.WaitStreamCount(t, wantStreams)
		return time.Since(start)
	}

	// Nominal: 100ms, 200ms, 400ms (capped), 400ms. Jitter is ±10%.
	e1 := killAndWait(2)
	e2 := killAndWait(3)
	e3 := killAndWait(4)
	e4 := killAndWait(5)

	for _, step := range []struct {
		name    string
		got     time.Duration
		atLeast time.Duration
	}{
		{"first backoff", e1, 80 * time.Millisecond},
		{"doubled backoff", e2, 170 * time.Millisecond},
		{"capped backoff", e3, 350 * time.Millisecond},
	} {
		if step.got < step.atLeast {
			t.Errorf("%s = %s, want >= %s", step.name, step.got, step.atLeast)
		}
	}
	// The cap stops the growth: the fifth stream must not wait longer than
	// the fourth by any meaningful margin.
	if e4 < 350*time.Millisecond {
		t.Errorf("capped backoff = %s, want >= 350ms", e4)
	}
	if e4 > 900*time.Millisecond {
		t.Errorf("capped backoff = %s, exceeded the cap by too much", e4)
	}
}

// waitFor polls cond until it holds or the deadline expires.
func waitFor(t *testing.T, cond func() bool, within time.Duration, what string) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// Scenario 8: Ready() stays false until every Required type has applied
// its first response, then flips.
func TestReadyGatedByRequiredTypes(t *testing.T) {
	applier := &recordingApplier{}
	srv, client, _ := startClient(t, applier)
	srv.WaitRequestCount(t, 2)

	if client.Ready() {
		t.Fatal("Ready() = true before any response")
	}

	srv.Push(xds.ClusterType, "v1", &clusterv3.Cluster{Name: "backend"})
	srv.WaitACK(t, xds.ClusterType, "v1")
	if client.Ready() {
		t.Fatal("Ready() = true with the required RDS still missing")
	}

	srv.Push(xds.RouteType, "v1", &routev3.RouteConfiguration{Name: "ai_routes"})
	srv.WaitACK(t, xds.RouteType, "v1")
	waitFor(t, client.Ready, 2*time.Second, "Ready() after both required ACKs")
}

// Scenario 9: a required type that never arrives marks the sync as stalled
// (FetchTimedOut) without stopping the client: a late push still lands and
// Ready() recovers.
func TestInitialFetchTimeout(t *testing.T) {
	applier := &recordingApplier{}
	srv, client, _ := startClientCfg(t, applier, nil, func(cfg *ads.Config) {
		cfg.InitialFetchTimeout = 60 * time.Millisecond
	})
	srv.WaitRequestCount(t, 2)

	srv.Push(xds.ClusterType, "v1", &clusterv3.Cluster{Name: "backend"})
	srv.WaitACK(t, xds.ClusterType, "v1")

	// RDS never arrives within the fetch timeout.
	time.Sleep(150 * time.Millisecond)
	if client.Ready() {
		t.Fatal("Ready() = true with RDS missing")
	}
	if !client.FetchTimedOut() {
		t.Error("FetchTimedOut() = false, want the stalled marker")
	}

	// The client kept its stream and subscription: the late RDS push is
	// applied, ACKed and Ready() recovers.
	srv.Push(xds.RouteType, "v1", &routev3.RouteConfiguration{Name: "ai_routes"})
	srv.WaitACK(t, xds.RouteType, "v1")
	waitFor(t, client.Ready, 2*time.Second, "Ready() after the late RDS ACK")
}

// Scenario 10: SetResourceNames emits a fresh request with the new names
// and the current ACK version, and rejects unknown types.
func TestSetResourceNamesEmitsRequest(t *testing.T) {
	applier := &recordingApplier{}
	srv, client, _ := startClient(t, applier)
	srv.WaitRequestCount(t, 2)

	srv.Push(xds.ClusterType, "v1", &clusterv3.Cluster{Name: "backend"})
	srv.WaitACK(t, xds.ClusterType, "v1")

	if err := client.SetResourceNames(xds.SecretType, []string{"s"}); err == nil {
		t.Error("SetResourceNames accepted a type with no subscription")
	}
	if err := client.SetResourceNames(xds.ClusterType, []string{"backend"}); err != nil {
		t.Fatalf("SetResourceNames: %v", err)
	}

	waitFor(t, func() bool {
		for _, req := range srv.Requests() {
			if req.Type != string(xds.ClusterType) || len(req.Names) != 1 || req.Names[0] != "backend" {
				continue
			}
			// The subscription-change request: current ACK version, no
			// nonce, never a NACK.
			return req.Version == "v1" && req.Nonce == "" && !req.NACK
		}
		return false
	}, 2*time.Second, "the subscription-change request")

	// The snapshot reflects the new names for admin output.
	for _, snap := range client.StateSnapshot() {
		if snap.TypeURL == xds.ClusterType {
			if len(snap.Names) != 1 || snap.Names[0] != "backend" {
				t.Errorf("StateSnapshot names = %v, want [backend]", snap.Names)
			}
			if snap.ACKVersion != "v1" || !snap.FirstACK {
				t.Errorf("StateSnapshot = %+v, want v1 applied", snap)
			}
		}
	}
}

// blockingApplier stalls every Apply on a gate, to block the coordinator
// and force the response inbox to overflow.
type blockingApplier struct {
	gate  chan struct{}
	mu    sync.Mutex
	calls []recordedApply
}

func (a *blockingApplier) Apply(typeURL xds.TypeURL, version string, resources []ads.Resource) error {
	a.mu.Lock()
	a.calls = append(a.calls, recordedApply{typeURL: typeURL, version: version})
	a.mu.Unlock()
	<-a.gate
	return nil
}

func (a *blockingApplier) snapshot() []recordedApply {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]recordedApply(nil), a.calls...)
}

func metricValue(t *testing.T, registry *stats.Registry, name string) float64 {
	t.Helper()
	for _, m := range registry.Snapshot() {
		if m.Name == name {
			return m.Value
		}
	}
	t.Fatalf("metric %q not registered", name)
	return 0
}

const clusterACKMetric = "xds.envoy_config_cluster_v3_Cluster.ack_total"

// Scenario 11: a response for an unsubscribed type is counted and ignored:
// no ACK, no NACK, no Applier call, and the stream stays alive.
func TestUnsubscribedTypeIgnored(t *testing.T) {
	applier := &recordingApplier{}
	registry := stats.NewRegistry()
	srv, client, _ := startClientCfg(t, applier, registry, nil)
	srv.WaitRequestCount(t, 2)

	// A type the client never subscribed to, with a payload that would be
	// invalid anyway: it must not even be inspected.
	srv.PushRaw(xds.SecretType, "v9", mustAny(t, &clusterv3.Cluster{Name: "not-a-secret"}))

	waitFor(t, func() bool {
		return metricValue(t, registry, "xds.unsolicited_response_total") >= 1
	}, 2*time.Second, "the unsolicited counter")

	for _, ack := range srv.Acks() {
		if ack.Type == string(xds.SecretType) {
			t.Errorf("unsolicited type was ACKed/NACKed: %+v", ack)
		}
	}
	for _, call := range applier.snapshot() {
		if call.typeURL == xds.SecretType {
			t.Errorf("unsolicited type reached the applier: %+v", call)
		}
	}

	// The stream survived: a normal push still applies and ACKs.
	srv.Push(xds.ClusterType, "v1", &clusterv3.Cluster{Name: "backend"})
	srv.WaitACK(t, xds.ClusterType, "v1")
	if got := metricValue(t, registry, clusterACKMetric); got != 1 {
		t.Errorf("%s = %v, want 1", clusterACKMetric, got)
	}
	if client.Ready() {
		t.Fatal("Ready() = true with the required RDS still missing")
	}
}

// Scenario 12: a stalled coordinator overflows the bounded inbox; the
// client tears the stream down and reconnects instead of skipping
// responses. The overflowed response is lost with the stream -- the
// control plane re-sends whatever was not ACKed.
func TestInboxOverflowReconnects(t *testing.T) {
	gate := make(chan struct{})
	var closeOnce sync.Once
	unblock := func() { closeOnce.Do(func() { close(gate) }) }
	applier := &blockingApplier{gate: gate}
	registry := stats.NewRegistry()
	srv, client, _ := startClientCfg(t, applier, registry, func(cfg *ads.Config) {
		cfg.InboxSize = 2
	})
	// Register unblock after startClientCfg so LIFO cleanup unblocks Apply
	// before stop() waits for client.Run to return if a Wait helper fails.
	t.Cleanup(unblock)
	srv.WaitRequestCount(t, 2)

	// Push v1 first and wait until the coordinator is actually blocked inside
	// Apply(v1), ensuring inbox is empty before filling it.
	srv.Push(xds.ClusterType, "v1", &clusterv3.Cluster{Name: "a"})
	waitFor(t, func() bool {
		return len(applier.snapshot()) >= 1
	}, 2*time.Second, "v1 entering Apply")

	// v2 and v3 fill the bounded inbox (size 2); v4 overflows it. Wait until
	// the receiver actually records the overflow before releasing gate, so
	// gate cannot unblock before v2..v4 traverse gRPC.
	srv.Push(xds.ClusterType, "v2", &clusterv3.Cluster{Name: "b"})
	srv.Push(xds.ClusterType, "v3", &clusterv3.Cluster{Name: "c"})
	srv.Push(xds.ClusterType, "v4", &clusterv3.Cluster{Name: "d"})
	waitFor(t, func() bool {
		return metricValue(t, registry, "xds.inbox_overflow_total") >= 1
	}, 2*time.Second, "inbox overflow")

	// Unblock: the coordinator finishes v1 and then processes the queued
	// overflow error, which ends the stream.
	unblock()
	srv.WaitStreamCount(t, 2)

	// v4 never reached the applier: it was dropped at the receiver, on
	// purpose, together with the stream.
	var versions []string
	for _, call := range applier.snapshot() {
		versions = append(versions, call.version)
	}
	if contains(versions, "v4") {
		t.Errorf("overflowed response v4 was applied: %v", versions)
	}
	if !contains(versions, "v1") {
		t.Errorf("in-flight v1 was lost: %v", versions)
	}

	// The killed handler must be fully gone before pushing again: while
	// both handlers are alive, either writer may consume the next push.
	srv.WaitActiveStreams(t, 1)
	srv.Push(xds.ClusterType, "v5", &clusterv3.Cluster{Name: "e"})
	srv.WaitACK(t, xds.ClusterType, "v5")
	calls := applier.snapshot()
	if last := calls[len(calls)-1]; last.version != "v5" {
		t.Errorf("last applied version = %q, want v5", last.version)
	}
	if snap := findSnapshot(t, client, xds.ClusterType); snap.ACKVersion != "v5" {
		t.Errorf("ACK version after reconnect = %q, want v5", snap.ACKVersion)
	}
}

func contains(values []string, want string) bool {
	for _, v := range values {
		if v == want {
			return true
		}
	}
	return false
}

func findSnapshot(t *testing.T, client *ads.Client, typeURL xds.TypeURL) ads.SubStateSnapshot {
	t.Helper()
	for _, snap := range client.StateSnapshot() {
		if snap.TypeURL == typeURL {
			return snap
		}
	}
	t.Fatalf("no snapshot for %s", typeURL)
	return ads.SubStateSnapshot{}
}

// Scenario 13: shutdown leaves no goroutine behind. Best-effort on the
// local machine (no -race here); CI runs the race detector.
func TestShutdownNoLeak(t *testing.T) {
	applier := &recordingApplier{}
	srv, _, stop := startClient(t, applier)
	srv.WaitRequestCount(t, 2)
	srv.Push(xds.ClusterType, "v1", &clusterv3.Cluster{Name: "backend"})
	srv.WaitACK(t, xds.ClusterType, "v1")

	// Baseline while everything is running: fake server, client, transport.
	baseline := runtime.NumGoroutine()

	stop()

	// The client's receiver and coordinator, plus the gRPC transport,
	// exit asynchronously after cancel.
	deadline := time.Now().Add(3 * time.Second)
	for runtime.NumGoroutine() > baseline && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if after := runtime.NumGoroutine(); after > baseline {
		t.Errorf("goroutines after shutdown = %d, baseline was %d (leak)", after, baseline)
	}
}

// TestConfigRequiredSyncsToSubscriptions verifies that specifying Config.Required
// alone (without duplicating Subscription.Required) gates Ready().
func TestConfigRequiredSyncsToSubscriptions(t *testing.T) {
	applier := &recordingApplier{}
	srv, client, _ := startClientCfg(t, applier, nil, func(cfg *ads.Config) {
		cfg.Subs = []ads.Subscription{
			{TypeURL: xds.ClusterType}, // Required intentionally left false
			{TypeURL: xds.RouteType, Names: []string{"ai_routes"}},
		}
		cfg.Required = []xds.TypeURL{xds.ClusterType, xds.RouteType}
	})
	srv.WaitRequestCount(t, 2)

	if client.Ready() {
		t.Fatal("Ready() = true before required types synced via Config.Required")
	}
	srv.Push(xds.ClusterType, "v1", &clusterv3.Cluster{Name: "backend"})
	srv.WaitACK(t, xds.ClusterType, "v1")
	if client.Ready() {
		t.Fatal("Ready() = true while RDS in Config.Required is still missing")
	}
	srv.Push(xds.RouteType, "v1", &routev3.RouteConfiguration{Name: "ai_routes"})
	srv.WaitACK(t, xds.RouteType, "v1")
	waitFor(t, client.Ready, 2*time.Second, "Ready() after Config.Required types ACKed")
}

// TestApplyFailureMetricSeparatedFromDecodeNACK verifies apply_failure_total
// increments on Applier errors and stays unchanged on wire decode errors.
func TestApplyFailureMetricSeparatedFromDecodeNACK(t *testing.T) {
	applier := &recordingApplier{}
	registry := stats.NewRegistry()
	srv, _, _ := startClientCfg(t, applier, registry, nil)
	srv.WaitRequestCount(t, 2)

	const nackMetric = "xds.envoy_config_cluster_v3_Cluster.nack_total"
	const applyFailMetric = "xds.envoy_config_cluster_v3_Cluster.apply_failure_total"

	// Wire decode error -> nack_total increments, apply_failure_total stays 0.
	srv.PushRaw(xds.ClusterType, "v1", mustAny(t, &routev3.RouteConfiguration{Name: "wrong"}))
	srv.WaitNACK(t, xds.ClusterType, "")
	if got := metricValue(t, registry, nackMetric); got != 1 {
		t.Fatalf("%s = %v, want 1", nackMetric, got)
	}
	if got := metricValue(t, registry, applyFailMetric); got != 0 {
		t.Fatalf("%s = %v, want 0 after wire decode NACK", applyFailMetric, got)
	}

	// Applier error -> both nack_total and apply_failure_total increment.
	applier.setFail(func(recordedApply) error { return errors.New("apply rejected") })
	srv.Push(xds.ClusterType, "v2", &clusterv3.Cluster{Name: "backend"})
	waitFor(t, func() bool {
		return metricValue(t, registry, applyFailMetric) == 1
	}, 2*time.Second, "apply_failure_total=1")
	if got := metricValue(t, registry, nackMetric); got != 2 {
		t.Fatalf("%s = %v, want 2", nackMetric, got)
	}
}

// TestBackoffResetsAfterHealthyStream verifies backoff returns to BackoffBase
// after a stream successfully processes a response.
func TestBackoffResetsAfterHealthyStream(t *testing.T) {
	applier := &recordingApplier{}
	srv, _, _ := startClientCfg(t, applier, nil, func(cfg *ads.Config) {
		cfg.BackoffBase = 50 * time.Millisecond
		cfg.BackoffMax = 400 * time.Millisecond
	})
	srv.WaitRequestCount(t, 2)

	// Ramp backoff up to cap (50 -> 100 -> 200 -> 400ms).
	for i := int64(2); i <= 4; i++ {
		srv.KillStream()
		srv.WaitStreamCount(t, i)
	}
	srv.WaitActiveStreams(t, 1)

	// Healthy traffic on stream 4 must reset backoff back to 50ms.
	srv.Push(xds.ClusterType, "v1", &clusterv3.Cluster{Name: "backend"})
	srv.WaitACK(t, xds.ClusterType, "v1")

	start := time.Now()
	srv.KillStream()
	srv.WaitStreamCount(t, 5)
	elapsed := time.Since(start)
	if elapsed > 200*time.Millisecond {
		t.Fatalf("reconnect after healthy stream took %s, expected reset near BackoffBase (50ms)", elapsed)
	}
}
