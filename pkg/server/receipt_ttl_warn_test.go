package server

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"go-voy/pkg/config"
	"go-voy/pkg/router"
)

func TestWarnIfRouteTimeoutExceedsReceiptTTL(t *testing.T) {
	prov, err := router.NewProvider(&config.RouteConfig{
		Name: "ai_routes",
		VirtualHosts: []config.VirtualHost{{
			Name:    "all",
			Domains: []string{"*"},
			Routes: []config.Route{
				{
					Name:  "short",
					Match: config.RouteMatch{Prefix: "/short"},
					Route: config.RouteAction{Cluster: "c1", Timeout: config.Duration(5 * time.Minute)},
				},
				{
					Name:  "long_stream",
					Match: config.RouteMatch{Prefix: "/long"},
					Route: config.RouteAction{Cluster: "c1", Timeout: config.Duration(35 * time.Minute)},
				},
			},
		}},
	})
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}

	var msgs []string
	capture := func(format string, args ...any) {
		msgs = append(msgs, fmt.Sprintf(format, args...))
	}

	// 1h <= 2 * 35m (70m) -> must warn and mention long_stream
	if !warnIfRouteTimeoutExceedsReceiptTTL("ai_routes", prov, time.Hour, capture) {
		t.Fatalf("expected warning when receiptTTL (1h) <= 2 * maxTimeout (35m)")
	}
	if len(msgs) != 1 || !strings.Contains(msgs[0], "long_stream") {
		t.Fatalf("unexpected warning messages: %v", msgs)
	}

	// 2h > 2 * 35m -> no warning
	msgs = nil
	if warnIfRouteTimeoutExceedsReceiptTTL("ai_routes", prov, 2*time.Hour, capture) {
		t.Fatalf("unexpected warning when receiptTTL (2h) > 2 * maxTimeout (35m): %v", msgs)
	}

	// Disabled (no Redis backend, receiptTTL == 0) -> no warning
	if warnIfRouteTimeoutExceedsReceiptTTL("ai_routes", prov, 0, capture) {
		t.Fatalf("unexpected warning when receiptTTL == 0")
	}
}
