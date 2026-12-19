// Command aigw-control-plane runs the reference UsageIngest, BillingIngest,
// and background reservation sweeper/reconciler service.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/controlplane"
	"go-voy/pkg/controlplane/ingest"
	"go-voy/pkg/controlplane/ledger"
	"go-voy/pkg/controlplane/reconcile"
	"go-voy/pkg/stats"
)

func main() {
	cfgPath := flag.String("c", "", "path to control-plane YAML config")
	healthcheckURL := flag.String("healthcheck", "", "probe HTTP health endpoint and exit")
	flag.Parse()

	if *healthcheckURL != "" {
		os.Exit(runHealthcheck(*healthcheckURL))
	}

	cfg := &controlplane.Config{}
	if *cfgPath != "" {
		var err error
		cfg, err = controlplane.LoadConfig(*cfgPath)
		if err != nil {
			log.Fatalf("load config: %v", err)
		}
	}
	cfg.ApplyDefaults()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	store, db, cleanupDB, err := openLedgerStore(ctx, cfg)
	if err != nil {
		log.Fatalf("ledger store init: %v", err)
	}
	defer func() {
		if cleanupDB != nil {
			_ = cleanupDB()
		}
	}()

	var opts []grpc.ServerOption
	if cfg.TLS != nil {
		creds, err := loadServerCreds(cfg.TLS.CAFile, cfg.TLS.CertFile, cfg.TLS.KeyFile, cfg.TLS.RequireClientCertificate)
		if err != nil {
			log.Fatalf("tls: %v", err)
		}
		opts = append(opts, grpc.Creds(creds))
	}

	reg := stats.NewRegistry()
	ing := ingest.NewServerWithAuthorizer(store, reg, cfg.BuildAuthorizer())

	usageLn, err := net.Listen("tcp", cfg.Server.UsageAddress)
	if err != nil {
		log.Fatalf("listen usage %s: %v", cfg.Server.UsageAddress, err)
	}
	billingLn, err := net.Listen("tcp", cfg.Server.BillingAddress)
	if err != nil {
		log.Fatalf("listen billing %s: %v", cfg.Server.BillingAddress, err)
	}
	healthSrv := newHealthServer(cfg.Server.HealthAddress, db)
	healthLn, err := net.Listen("tcp", cfg.Server.HealthAddress)
	if err != nil {
		log.Fatalf("listen health %s: %v", cfg.Server.HealthAddress, err)
	}

	usageSrv := grpc.NewServer(opts...)
	aigwv1.RegisterUsageIngestServer(usageSrv, ing)
	billingSrv := grpc.NewServer(opts...)
	aigwv1.RegisterBillingIngestServer(billingSrv, ing)

	go func() {
		if err := usageSrv.Serve(usageLn); err != nil {
			log.Printf("usage ingest stopped: %v", err)
		}
	}()
	go func() {
		if err := billingSrv.Serve(billingLn); err != nil {
			log.Printf("billing ingest stopped: %v", err)
		}
	}()
	go func() {
		if err := healthSrv.Serve(healthLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("health server stopped: %v", err)
		}
	}()

	sweepInterval, _ := time.ParseDuration(cfg.Server.SweepInterval)
	if sweepInterval <= 0 {
		sweepInterval = 10 * time.Second
	}
	sweepDone := make(chan struct{})
	go func() {
		defer close(sweepDone)
		reconcile.NewSweeper(store, reg).Run(ctx, sweepInterval)
	}()

	mode := "in-memory (NON-PERSISTENT)"
	if db != nil {
		mode = "postgres"
	}
	log.Printf("aigw-control-plane started: mode=%s usage=%s billing=%s health=%s",
		mode, cfg.Server.UsageAddress, cfg.Server.BillingAddress, cfg.Server.HealthAddress)

	<-ctx.Done()
	usageSrv.GracefulStop()
	billingSrv.GracefulStop()
	<-sweepDone

	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = healthSrv.Shutdown(shutCtx)
}

func runHealthcheck(targetURL string) int {
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get(targetURL)
	if err != nil {
		return 1
	}
	_ = resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return 0
	}
	return 1
}

// openLedgerStore selects PostgresStore when DSN env is populated and NEVER
// falls back silently to MemoryStore if Postgres connection or migration fails.
func openLedgerStore(ctx context.Context, cfg *controlplane.Config) (ledger.LedgerStore, *sql.DB, func() error, error) {
	cfg.ApplyDefaults()
	dsnEnv := cfg.Storage.Postgres.DSNEnv
	if dsnEnv == "" {
		dsnEnv = "AIGW_POSTGRES_DSN"
	}
	dsn := os.Getenv(dsnEnv)
	if dsn == "" {
		if cfg.Storage.Postgres.Require {
			return nil, nil, nil, fmt.Errorf("storage.postgres.require is true, but %s is empty", dsnEnv)
		}
		log.Printf("WARNING: %s is empty; running with IN-MEMORY ledger (NON-PERSISTENT)", dsnEnv)
		return ledger.NewMemoryStore(), nil, nil, nil
	}

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("open postgres driver (%s): %w", dsnEnv, err)
	}
	db.SetMaxOpenConns(cfg.Storage.Postgres.MaxOpenConns)
	db.SetMaxIdleConns(cfg.Storage.Postgres.MaxIdleConns)
	if life, err := time.ParseDuration(cfg.Storage.Postgres.ConnMaxLifetime); err == nil && life > 0 {
		db.SetConnMaxLifetime(life)
	}

	pingTimeout := 5 * time.Second
	if pt, err := time.ParseDuration(cfg.Storage.Postgres.PingTimeout); err == nil && pt > 0 {
		pingTimeout = pt
	}
	pingCtx, cancel := context.WithTimeout(ctx, pingTimeout)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return nil, nil, nil, fmt.Errorf("ping postgres (%s): %w", dsnEnv, err)
	}

	pgStore := ledger.NewPostgresStore(db)
	if cfg.PostgresAutoMigrate() {
		migCtx, mCancel := context.WithTimeout(ctx, 15*time.Second)
		defer mCancel()
		if err := pgStore.InitSchema(migCtx); err != nil {
			_ = db.Close()
			return nil, nil, nil, fmt.Errorf("init postgres schema (%s): %w", dsnEnv, err)
		}
	}
	return pgStore, db, db.Close, nil
}

func newHealthServer(addr string, db *sql.DB) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if db != nil {
			pingCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
			defer cancel()
			if err := db.PingContext(pingCtx); err != nil {
				http.Error(w, "postgres not ready", http.StatusServiceUnavailable)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	return &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
}

func loadServerCreds(caFile, certFile, keyFile string, requireClient bool) (credentials.TransportCredentials, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	tlsCfg := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
	}
	if caFile != "" {
		caBytes, err := os.ReadFile(caFile)
		if err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caBytes) {
			return nil, fmt.Errorf("no valid CA certificates in %s", caFile)
		}
		tlsCfg.ClientCAs = pool
		if requireClient {
			tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
		}
	}
	return credentials.NewTLS(tlsCfg), nil
}
