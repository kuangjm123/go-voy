package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"go-voy/pkg/controlplane"
)

func TestOpenLedgerStoreFailFastAndMemoryModes(t *testing.T) {
	ctx := context.Background()

	// 1. Explicit invalid PG DSN must fail fast (never fall back to MemoryStore).
	t.Setenv("TEST_AIGW_PG_DSN", "postgres://invalid:invalid@127.0.0.1:1/nonexistent?sslmode=disable")
	cfg := &controlplane.Config{}
	cfg.Storage.Postgres.DSNEnv = "TEST_AIGW_PG_DSN"
	cfg.Storage.Postgres.PingTimeout = "150ms"
	store, db, cleanup, err := openLedgerStore(ctx, cfg)
	if err == nil {
		if cleanup != nil {
			_ = cleanup()
		}
		t.Fatalf("expected fail-fast error on unreachable postgres, got store=%T db=%v", store, db)
	}

	// 2. Empty DSN + require=true must fail fast.
	t.Setenv("TEST_AIGW_PG_DSN", "")
	cfg.Storage.Postgres.Require = true
	if _, _, _, err := openLedgerStore(ctx, cfg); err == nil {
		t.Fatalf("expected fail-fast error when require=true and DSN empty")
	}

	// 3. Empty DSN + require=false selects explicit non-persistent MemoryStore.
	cfg.Storage.Postgres.Require = false
	store, db, cleanup, err = openLedgerStore(ctx, cfg)
	if err != nil {
		t.Fatalf("unexpected error in in-memory mode: %v", err)
	}
	if store == nil || db != nil || cleanup != nil {
		t.Fatalf("expected non-nil MemoryStore and nil db/cleanup, got store=%v db=%v", store, db)
	}
}

func TestHealthServerEndpoints(t *testing.T) {
	srv := newHealthServer(":0", nil)
	rec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected /healthz 200, got %d", rec.Code)
	}
	rec2 := httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec2.Code != http.StatusOK {
		t.Fatalf("expected /readyz 200 without DB, got %d", rec2.Code)
	}
}
