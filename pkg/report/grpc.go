package report

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/config"
	"go-voy/pkg/stats"
)

type grpcUsageReporter struct {
	conn   *grpc.ClientConn
	worker *batchWorker
}

type grpcBillingReporter struct {
	conn   *grpc.ClientConn
	worker *batchWorker
}

// NewGRPCUsageReporter creates a durable batch gRPC UsageReporter.
func NewGRPCUsageReporter(cfg *config.ReportChannelConfig, registry *stats.Registry, dialOpts ...grpc.DialOption) (UsageReporter, error) {
	if cfg == nil {
		return NoopUsageReporter{}, nil
	}
	conn, err := dialReportGRPC(cfg, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("report.usage: %w", err)
	}
	dir := cfg.OutboxDir
	if dir == "" {
		dir, err = os.MkdirTemp("", "govoy-usage-outbox-*")
		if err != nil {
			_ = conn.Close()
			return nil, err
		}
	}
	ob, err := OpenOutbox(dir, OutboxConfig{
		MaxBytes: cfg.MaxOutboxBytes,
		MaxItems: cfg.MaxQueueItems,
	})
	if err != nil {
		_ = conn.Close()
		return nil, err
	}

	batchSize := cfg.BatchSize
	if batchSize <= 0 {
		batchSize = 200
	}
	flushInterval := cfg.FlushInterval.Std()
	if flushInterval <= 0 {
		flushInterval = time.Second
	}
	client := aigwv1.NewUsageIngestClient(conn)
	sender := func(ctx context.Context, records []OutboxRecord) (*aigwv1.Ack, error) {
		reports := make([]*aigwv1.UsageReport, 0, len(records))
		for _, r := range records {
			var rep aigwv1.UsageReport
			if err := proto.Unmarshal(r.Payload, &rep); err != nil {
				continue
			}
			reports = append(reports, &rep)
		}
		if len(reports) == 0 {
			return &aigwv1.Ack{}, nil
		}
		return client.Report(ctx, &aigwv1.UsageBatch{Reports: reports})
	}

	w := newBatchWorker(workerConfig{
		Channel:        "usage",
		BatchSize:      batchSize,
		FlushInterval:  flushInterval,
		RequestTimeout: cfg.RequestTimeout.Std(),
		WarnOnDrop:     false,
	}, ob, sender, newChannelMetrics(registry, "usage"))

	return &grpcUsageReporter{conn: conn, worker: w}, nil
}

func (r *grpcUsageReporter) ReportUsage(ev *aigwv1.UsageReport) error {
	if ev == nil {
		return nil
	}
	b, err := proto.Marshal(ev)
	if err != nil {
		return err
	}
	return r.worker.enqueue(ev.GetEventId(), b)
}

func (r *grpcUsageReporter) Flush(ctx context.Context) error { return r.worker.flush(ctx) }
func (r *grpcUsageReporter) Status() ChannelStatus           { return r.worker.status() }
func (r *grpcUsageReporter) Close(ctx context.Context) error {
	err := r.worker.close(ctx)
	_ = r.conn.Close()
	return err
}

// NewGRPCBillingReporter creates a durable batch gRPC BillingReporter.
func NewGRPCBillingReporter(cfg *config.ReportChannelConfig, registry *stats.Registry, dialOpts ...grpc.DialOption) (BillingReporter, error) {
	if cfg == nil {
		return NoopBillingReporter{}, nil
	}
	conn, err := dialReportGRPC(cfg, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("report.billing: %w", err)
	}
	ob, err := OpenOutbox(cfg.OutboxDir, OutboxConfig{
		MaxBytes:    cfg.MaxOutboxBytes,
		MaxItems:    cfg.MaxQueueItems,
		SyncOnWrite: true,
	})
	if err != nil {
		_ = conn.Close()
		return nil, err
	}

	batchSize := cfg.BatchSize
	if batchSize <= 0 {
		batchSize = 100
	}
	flushInterval := cfg.FlushInterval.Std()
	if flushInterval <= 0 {
		flushInterval = 500 * time.Millisecond
	}
	client := aigwv1.NewBillingIngestClient(conn)
	sender := func(ctx context.Context, records []OutboxRecord) (*aigwv1.Ack, error) {
		events := make([]*aigwv1.BillingEvent, 0, len(records))
		for _, r := range records {
			var ev aigwv1.BillingEvent
			if err := proto.Unmarshal(r.Payload, &ev); err != nil {
				continue
			}
			events = append(events, &ev)
		}
		if len(events) == 0 {
			return &aigwv1.Ack{}, nil
		}
		return client.Publish(ctx, &aigwv1.BillingBatch{Events: events})
	}

	w := newBatchWorker(workerConfig{
		Channel:        "billing",
		BatchSize:      batchSize,
		FlushInterval:  flushInterval,
		RequestTimeout: cfg.RequestTimeout.Std(),
		WarnOnDrop:     true,
	}, ob, sender, newChannelMetrics(registry, "billing"))

	return &grpcBillingReporter{conn: conn, worker: w}, nil
}

func (r *grpcBillingReporter) PublishBilling(ev *aigwv1.BillingEvent) error {
	if ev == nil {
		return nil
	}
	b, err := proto.Marshal(ev)
	if err != nil {
		return err
	}
	return r.worker.enqueue(ev.GetEventId(), b)
}

func (r *grpcBillingReporter) Flush(ctx context.Context) error { return r.worker.flush(ctx) }
func (r *grpcBillingReporter) Status() ChannelStatus           { return r.worker.status() }
func (r *grpcBillingReporter) Close(ctx context.Context) error {
	err := r.worker.close(ctx)
	_ = r.conn.Close()
	return err
}

func dialReportGRPC(cfg *config.ReportChannelConfig, extra ...grpc.DialOption) (*grpc.ClientConn, error) {
	creds := insecure.NewCredentials()
	if cfg.TLS != nil {
		caBytes, err := os.ReadFile(cfg.TLS.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read ca_file %q: %w", cfg.TLS.CAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caBytes) {
			return nil, fmt.Errorf("invalid PEM in ca_file %q", cfg.TLS.CAFile)
		}
		tlsCfg := &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    pool,
			ServerName: cfg.ServerName,
		}
		if cfg.TLS.CertFile != "" || cfg.TLS.KeyFile != "" {
			cert, err := tls.LoadX509KeyPair(cfg.TLS.CertFile, cfg.TLS.KeyFile)
			if err != nil {
				return nil, fmt.Errorf("load client keypair: %w", err)
			}
			tlsCfg.Certificates = []tls.Certificate{cert}
		}
		creds = credentials.NewTLS(tlsCfg)
	}
	opts := append([]grpc.DialOption{grpc.WithTransportCredentials(creds)}, extra...)
	return grpc.NewClient(cfg.GRPCAddress, opts...)
}
