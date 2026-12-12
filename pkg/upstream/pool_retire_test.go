package upstream

import (
	"context"
	"errors"
	"fmt"
	"io"
	nethttp "net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go-voy/pkg/config"
	"go-voy/pkg/stats"
)

func hostPortOf(t *testing.T, serverURL string) (string, uint32) {
	t.Helper()
	u, err := url.Parse(serverURL)
	if err != nil {
		t.Fatalf("parse URL %q: %v", serverURL, err)
	}
	var port uint32
	if _, err := fmt.Sscanf(u.Port(), "%d", &port); err != nil {
		t.Fatalf("parse port %q: %v", u.Port(), err)
	}
	return u.Hostname(), port
}

func makeClusterConfig(name, host string, port uint32, maxConns int) config.Cluster {
	return config.Cluster{
		Name:           name,
		Type:           "STATIC",
		LBPolicy:       "ROUND_ROBIN",
		ConnectTimeout: config.Duration(time.Second),
		IdleTimeout:    config.Duration(30 * time.Second),
		MaxConnections: maxConns,
		LoadAssignment: config.LoadAssignment{
			ClusterName: name,
			Endpoints: []config.LocalityEndpoints{{
				LBEndpoints: []config.LBEndpoint{{
					Endpoint: config.Endpoint{
						Address: config.Address{
							SocketAddress: config.SocketAddress{Address: host, PortValue: port},
						},
					},
				}},
			}},
		},
	}
}

func TestConnPoolMaxConnectionsOneSequentialAndConcurrent(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		hits.Add(1)
		time.Sleep(10 * time.Millisecond)
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	addr := srv.Listener.Addr().String()
	pool := newConnPool(addr, PoolConfig{
		ConnectTimeout: time.Second,
		IdleTimeout:    5 * time.Second,
		MaxConnections: 1,
	})
	defer pool.close()

	// Sequential reuse must not leak slots.
	for i := 0; i < 5; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		req, _ := nethttp.NewRequest(nethttp.MethodGet, srv.URL+"/", nil)
		req.Host = addr
		resp, err := pool.roundTrip(ctx, req)
		cancel()
		if err != nil {
			t.Fatalf("sequential roundTrip %d: %v", i, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}

	// Concurrent callers with MaxConnections=1 must serialize cleanly and wake on release.
	var wg sync.WaitGroup
	errs := make(chan error, 6)
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			req, _ := nethttp.NewRequest(nethttp.MethodGet, srv.URL+"/", nil)
			req.Host = addr
			resp, err := pool.roundTrip(ctx, req)
			if err != nil {
				errs <- err
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent roundTrip: %v", err)
	}
	if hits.Load() != 11 {
		t.Fatalf("hits = %d, want 11", hits.Load())
	}
}

func TestConnPoolIdleExpiry(t *testing.T) {
	var dials atomic.Int64
	srv := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	addr := srv.Listener.Addr().String()
	pool := newConnPool(addr, PoolConfig{
		ConnectTimeout: time.Second,
		IdleTimeout:    20 * time.Millisecond,
		MaxConnections: 1,
	})
	pool.onConnect = func() { dials.Add(1) }
	defer pool.close()

	for i := 0; i < 2; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		req, _ := nethttp.NewRequest(nethttp.MethodGet, srv.URL+"/", nil)
		req.Host = addr
		resp, err := pool.roundTrip(ctx, req)
		cancel()
		if err != nil {
			t.Fatalf("roundTrip %d: %v", i, err)
		}
		_ = resp.Body.Close()
		time.Sleep(40 * time.Millisecond)
	}
	if dials.Load() != 2 {
		t.Fatalf("dials = %d, want 2 after idle expiry", dials.Load())
	}
}

func TestConnPoolConcurrentCancelAndClose(t *testing.T) {
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	srv := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		if r.URL.Path == "/block" {
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	addr := srv.Listener.Addr().String()
	pool := newConnPool(addr, PoolConfig{
		ConnectTimeout: time.Second,
		IdleTimeout:    5 * time.Second,
		MaxConnections: 1,
	})
	defer pool.close()

	// Occupy the single slot with an in-flight /block request.
	inFlightDone := make(chan error, 1)
	inFlightCtx, cancelInFlight := context.WithCancel(context.Background())
	go func() {
		req, _ := nethttp.NewRequest(nethttp.MethodGet, srv.URL+"/block", nil)
		req.Host = addr
		resp, err := pool.roundTrip(inFlightCtx, req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		inFlightDone <- err
	}()
	<-started

	// Waiter canceled while blocked in acquire must return context.Canceled without leaking slots.
	waiterCtx, cancelWaiter := context.WithCancel(context.Background())
	waiterDone := make(chan error, 1)
	go func() {
		req, _ := nethttp.NewRequest(nethttp.MethodGet, srv.URL+"/wait", nil)
		req.Host = addr
		resp, err := pool.roundTrip(waiterCtx, req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		waiterDone <- err
	}()
	time.Sleep(30 * time.Millisecond)
	cancelWaiter()
	if err := <-waiterDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled waiter err = %v, want context.Canceled", err)
	}

	// Cancel the in-flight request itself: roundTrip must unblock promptly and release its slot.
	cancelInFlight()
	select {
	case err := <-inFlightDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled in-flight err = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight roundTrip did not unblock on context cancel")
	}

	// Slot must be usable again after both cancellations.
	req, _ := nethttp.NewRequest(nethttp.MethodGet, srv.URL+"/ok", nil)
	req.Host = addr
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	resp, err := pool.roundTrip(ctx, req)
	cancel()
	if err != nil {
		t.Fatalf("post-cancel roundTrip failed: %v", err)
	}
	_ = resp.Body.Close()

	// Close path: close() must unblock any waiter and reject subsequent acquires.
	close(release)
	pool2 := newConnPool(addr, PoolConfig{
		ConnectTimeout: time.Second,
		IdleTimeout:    5 * time.Second,
		MaxConnections: 1,
	})
	pc, err := pool2.acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	blockedAcquire := make(chan error, 1)
	go func() {
		_, err := pool2.acquire(context.Background())
		blockedAcquire <- err
	}()
	time.Sleep(30 * time.Millisecond)
	pool2.close()
	select {
	case err := <-blockedAcquire:
		if !errors.Is(err, errPoolClosed) {
			t.Fatalf("blocked acquire after close = %v, want errPoolClosed", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked acquire did not wake on pool.close()")
	}
	pool2.release(pc, true)
	if _, err := pool2.acquire(context.Background()); !errors.Is(err, errPoolClosed) {
		t.Fatalf("acquire on closed pool = %v, want errPoolClosed", err)
	}
}

func TestClusterManagerSyncDynamicStaticOwnershipAndRetiring(t *testing.T) {
	inFlightStarted := make(chan struct{})
	releaseInFlight := make(chan struct{})
	srv1 := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		if r.URL.Path == "/slow" {
			close(inFlightStarted)
			<-releaseInFlight
		}
		_, _ = w.Write([]byte("v1"))
	}))
	defer srv1.Close()

	srv2 := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		_, _ = w.Write([]byte("v2"))
	}))
	defer srv2.Close()

	h1, p1 := hostPortOf(t, srv1.URL)
	h2, p2 := hostPortOf(t, srv2.URL)

	mgr := NewManager(stats.NewRegistry().Scope(""))
	mgr.SetRetireTiming(25*time.Millisecond, 2*time.Second)
	defer mgr.Close()

	if err := mgr.AddStatic(makeClusterConfig("static_obs", h1, p1, 4)); err != nil {
		t.Fatalf("AddStatic: %v", err)
	}
	if err := mgr.SyncDynamic([]config.Cluster{makeClusterConfig("dyn", h1, p1, 4)}); err != nil {
		t.Fatalf("SyncDynamic v1: %v", err)
	}

	// Reject attempts to overwrite static clusters.
	if err := mgr.SyncDynamic([]config.Cluster{makeClusterConfig("static_obs", h2, p2, 4)}); err == nil {
		t.Fatal("expected error overwriting static cluster")
	}
	if mgr.Get("static_obs") == nil || mgr.Get("dyn") == nil {
		t.Fatal("static or dynamic cluster missing after rejected sync")
	}

	// Unchanged dynamic cluster must keep the exact *Cluster pointer.
	dynV1 := mgr.Get("dyn")
	if err := mgr.SyncDynamic([]config.Cluster{makeClusterConfig("dyn", h1, p1, 4)}); err != nil {
		t.Fatalf("SyncDynamic idempotent: %v", err)
	}
	if mgr.Get("dyn") != dynV1 {
		t.Fatal("unchanged dynamic cluster was rebuilt instead of reused")
	}

	// Start an in-flight request against dynV1 before replacing it.
	done := make(chan error, 1)
	go func() {
		releaseRef := dynV1.BeginUse()
		defer releaseRef()
		host := dynV1.PickHost(&LBContext{Attempt: 1})
		req, _ := nethttp.NewRequest(nethttp.MethodGet, "http://"+host.Address+"/slow", nil)
		resp, err := host.RoundTrip(context.Background(), req)
		if err != nil {
			done <- err
			return
		}
		_ = resp.Body.Close()
		done <- nil
	}()

	<-inFlightStarted

	// Replace dyn with srv2 while /slow is still in flight on dynV1.
	if err := mgr.SyncDynamic([]config.Cluster{makeClusterConfig("dyn", h2, p2, 4)}); err != nil {
		t.Fatalf("SyncDynamic v2: %v", err)
	}
	if mgr.Get("static_obs") == nil {
		t.Fatal("static cluster deleted by SyncDynamic")
	}
	if mgr.RetiringCount() != 1 {
		t.Fatalf("RetiringCount = %d, want 1", mgr.RetiringCount())
	}

	// Wait past retireGrace while in-flight is still active; dynV1 must remain open.
	time.Sleep(60 * time.Millisecond)
	if dynV1.closed.Load() {
		t.Fatal("retiring cluster closed while in-flight request was still active")
	}

	close(releaseInFlight)
	if err := <-done; err != nil {
		t.Fatalf("in-flight request failed during cluster update: %v", err)
	}

	// Wait for retiring reaper to finish closing dynV1.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if mgr.RetiringCount() == 0 && dynV1.closed.Load() {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if mgr.RetiringCount() != 0 || !dynV1.closed.Load() {
		t.Fatalf("retiring cluster did not close cleanly: retiring=%d closed=%v", mgr.RetiringCount(), dynV1.closed.Load())
	}
}
