package listener

import (
	"bufio"
	"fmt"
	"net"
	"testing"
	"time"

	"go-voy/pkg/buffer"
	"go-voy/pkg/network"
	"go-voy/pkg/stats"
)

func TestFilterChainSNIAndALPNMatching(t *testing.T) {
	mgr, err := NewFilterChainManager([]FilterChainConfig{
		{Name: "default"},
		{
			Name: "wildcard-api",
			Match: &FilterChainMatch{
				ServerNames:          []string{"*.example.com"},
				ApplicationProtocols: []string{"http/1.1"},
			},
		},
		{
			Name: "exact-ai",
			Match: &FilterChainMatch{
				ServerNames:          []string{"ai.example.com"},
				ApplicationProtocols: []string{"h2"},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	if got := mgr.FindChain(ChainInfo{ServerName: "ai.example.com", ApplicationProtocol: "h2"}).Name(); got != "exact-ai" {
		t.Fatalf("expected exact-ai, got %q", got)
	}
	if got := mgr.FindChain(ChainInfo{ServerName: "chat.example.com", ApplicationProtocol: "http/1.1"}).Name(); got != "wildcard-api" {
		t.Fatalf("expected wildcard-api, got %q", got)
	}
	if got := mgr.FindChain(ChainInfo{ServerName: "other.org", ApplicationProtocol: "http/1.1"}).Name(); got != "default" {
		t.Fatalf("expected default, got %q", got)
	}
}

func echoFilterFactory(tag string) network.FilterFactory {
	return func(cb network.FilterCallbacks) network.Filter {
		return &tagFilter{cb: cb, tag: tag}
	}
}

type tagFilter struct {
	network.PassThroughFilter
	cb  network.FilterCallbacks
	tag string
}

func (f *tagFilter) OnData(data *buffer.Buffer, _ bool) network.FilterStatus {
	payload := data.Drain(data.Len())
	_, _ = f.cb.Connection().Write([]byte(f.tag + ":" + string(payload)))
	return network.Continue
}

func TestListenerHitlessInPlaceUpdatePreservesActiveConnections(t *testing.T) {
	reg := stats.NewRegistry()
	mgr := NewManager(reg)
	defer mgr.Close()

	// Pick a free port.
	tmpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := tmpLn.Addr().String()
	_ = tmpLn.Close()

	if err := mgr.AddOrUpdate(ListenerConfig{
		Name:         "ingress",
		Address:      addr,
		FilterChains: []FilterChainConfig{{Name: "v1", Filters: []network.FilterFactory{echoFilterFactory("v1")}}},
	}); err != nil {
		t.Fatal(err)
	}

	// Open a long-lived connection (simulating SSE stream) before update.
	conn1, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn1.Close()

	_, _ = fmt.Fprint(conn1, "hello\n")
	line1, err := bufio.NewReader(conn1).ReadString('\n')
	if err != nil || line1 != "v1:hello\n" {
		t.Fatalf("conn1 before update: got %q err=%v", line1, err)
	}

	// Perform in-place hot update on the same address.
	if err := mgr.AddOrUpdate(ListenerConfig{
		Name:         "ingress",
		Address:      addr,
		FilterChains: []FilterChainConfig{{Name: "v2", Filters: []network.FilterFactory{echoFilterFactory("v2")}}},
	}); err != nil {
		t.Fatalf("AddOrUpdate in-place: %v", err)
	}

	// Existing connection MUST remain alive and continue using its v1 pipeline.
	_, _ = fmt.Fprint(conn1, "still-alive\n")
	line1b, err := bufio.NewReader(conn1).ReadString('\n')
	if err != nil || line1b != "v1:still-alive\n" {
		t.Fatalf("conn1 after update dropped or corrupted: got %q err=%v", line1b, err)
	}

	// New connections MUST use the updated v2 pipeline.
	conn2, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn2.Close()
	_, _ = fmt.Fprint(conn2, "world\n")
	line2, err := bufio.NewReader(conn2).ReadString('\n')
	if err != nil || line2 != "v2:world\n" {
		t.Fatalf("conn2 after update: got %q err=%v", line2, err)
	}
}
