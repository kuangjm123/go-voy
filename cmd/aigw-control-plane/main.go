// Command aigw-control-plane runs the reference UsageIngest, BillingIngest,
// and background reservation sweeper/reconciler service.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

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
	flag.Parse()

	cfg := &controlplane.Config{}
	cfg.Server.UsageAddress = "0.0.0.0:18011"
	cfg.Server.BillingAddress = "0.0.0.0:18012"
	cfg.Server.SweepInterval = "10s"
	if *cfgPath != "" {
		var err error
		cfg, err = controlplane.LoadConfig(*cfgPath)
		if err != nil {
			log.Fatalf("load config: %v", err)
		}
	}

	var opts []grpc.ServerOption
	if cfg.TLS != nil {
		creds, err := loadServerCreds(cfg.TLS.CAFile, cfg.TLS.CertFile, cfg.TLS.KeyFile, cfg.TLS.RequireClientCertificate)
		if err != nil {
			log.Fatalf("tls: %v", err)
		}
		opts = append(opts, grpc.Creds(creds))
	}

	reg := stats.NewRegistry()
	store := ledger.NewMemoryStore()
	ing := ingest.NewServerWithAuthorizer(store, reg, cfg.BuildAuthorizer())

	usageLn, err := net.Listen("tcp", cfg.Server.UsageAddress)
	if err != nil {
		log.Fatalf("listen usage %s: %v", cfg.Server.UsageAddress, err)
	}
	billingLn, err := net.Listen("tcp", cfg.Server.BillingAddress)
	if err != nil {
		log.Fatalf("listen billing %s: %v", cfg.Server.BillingAddress, err)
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

	sweepInterval, _ := time.ParseDuration(cfg.Server.SweepInterval)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go reconcile.NewSweeper(store, reg).Run(ctx, sweepInterval)

	log.Printf("aigw-control-plane started: usage=%s billing=%s", cfg.Server.UsageAddress, cfg.Server.BillingAddress)
	<-ctx.Done()
	usageSrv.GracefulStop()
	billingSrv.GracefulStop()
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
		pool.AppendCertsFromPEM(caBytes)
		tlsCfg.ClientCAs = pool
		if requireClient {
			tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
		}
	}
	return credentials.NewTLS(tlsCfg), nil
}
