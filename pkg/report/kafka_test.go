package report

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/config"
	"go-voy/pkg/stats"
)

type fakeKafkaProducer struct {
	mu      sync.Mutex
	records []*kgo.Record
	failIdx map[int]error // fail specific record index on first call
	calls   int
	closed  bool
}

func (f *fakeKafkaProducer) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	res := make(kgo.ProduceResults, len(rs))
	for i, r := range rs {
		if f.calls == 1 && f.failIdx != nil {
			if err, ok := f.failIdx[i]; ok {
				res[i] = kgo.ProduceResult{Record: r, Err: err}
				continue
			}
		}
		cp := *r
		cp.Key = append([]byte(nil), r.Key...)
		cp.Value = append([]byte(nil), r.Value...)
		f.records = append(f.records, &cp)
		res[i] = kgo.ProduceResult{Record: r}
	}
	return res
}

func (f *fakeKafkaProducer) Close() {
	f.mu.Lock()
	f.closed = true
	f.mu.Unlock()
}

func TestKafkaBillingReporter_PartitionKeyAndPartialRetry(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "billing-outbox")
	reg := stats.NewRegistry()
	prod := &fakeKafkaProducer{
		failIdx: map[int]error{1: errors.New("broker leader election")},
	}
	cfg := &config.ReportChannelConfig{
		Backend:       "kafka",
		OutboxDir:     dir,
		BatchSize:     10,
		FlushInterval: config.Duration(5 * time.Second),
		Kafka: &config.KafkaChannelConfig{
			Brokers: []string{"127.0.0.1:9092"},
			Topic:   "aigw.billing.v1",
		},
	}
	rep, err := newKafkaBillingReporterWithProducer(cfg, prod, reg)
	if err != nil {
		t.Fatalf("newKafkaBillingReporterWithProducer: %v", err)
	}
	defer func() { _ = rep.Close(context.Background()) }()

	ev1 := &aigwv1.BillingEvent{
		EventId:       "ev-1",
		RequestUuid:   "req-1",
		ReservationId: "res-100",
		NodeId:        "node-a",
		Identity:      &aigwv1.RequestIdentity{TeamId: "team-1"},
		EventType:     aigwv1.BillingEventType_BILLING_RESERVE,
	}
	ev2 := &aigwv1.BillingEvent{
		EventId:       "ev-2",
		RequestUuid:   "req-1",
		ReservationId: "res-100",
		NodeId:        "node-a",
		Identity:      &aigwv1.RequestIdentity{TeamId: "team-1"},
		EventType:     aigwv1.BillingEventType_BILLING_SETTLE,
	}
	if err := rep.PublishBilling(ev1); err != nil {
		t.Fatalf("PublishBilling ev1: %v", err)
	}
	if err := rep.PublishBilling(ev2); err != nil {
		t.Fatalf("PublishBilling ev2: %v", err)
	}

	// First flush: ev-1 succeeds and commits, ev-2 fails and remains in outbox.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := rep.Flush(ctx); err == nil {
		t.Fatalf("expected first flush to report incomplete batch on partial failure")
	}
	if st := rep.Status(); st.QueueDepth != 1 {
		t.Fatalf("expected 1 remaining outbox item after partial failure, got %d", st.QueueDepth)
	}

	// Second flush: ev-2 succeeds and drains outbox to 0.
	if err := rep.Flush(ctx); err != nil {
		t.Fatalf("second flush failed: %v", err)
	}
	if st := rep.Status(); st.QueueDepth != 0 {
		t.Fatalf("expected empty outbox after retry flush, got %d", st.QueueDepth)
	}

	prod.mu.Lock()
	defer prod.mu.Unlock()
	if len(prod.records) != 2 {
		t.Fatalf("expected 2 produced records, got %d", len(prod.records))
	}
	for i, rec := range prod.records {
		if rec.Topic != "aigw.billing.v1" {
			t.Fatalf("record[%d] topic=%q", i, rec.Topic)
		}
		if string(rec.Key) != "res-100" {
			t.Fatalf("record[%d] partition key=%q, want res-100", i, string(rec.Key))
		}
		var decoded aigwv1.BillingEvent
		if err := proto.Unmarshal(rec.Value, &decoded); err != nil {
			t.Fatalf("unmarshal record[%d]: %v", i, err)
		}
		hdrs := make(map[string]string, len(rec.Headers))
		for _, h := range rec.Headers {
			hdrs[h.Key] = string(h.Value)
		}
		if hdrs[HeaderEventID] != decoded.EventId || hdrs[HeaderTeamID] != "team-1" || hdrs[HeaderContentType] != "application/x-protobuf" {
			t.Fatalf("unexpected headers on record[%d]: %v", i, hdrs)
		}
	}
}

func TestKafkaUsageReporter_PartitionKeyRequestUUID(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "usage-outbox")
	prod := &fakeKafkaProducer{}
	cfg := &config.ReportChannelConfig{
		Backend:       "kafka",
		OutboxDir:     dir,
		BatchSize:     10,
		FlushInterval: config.Duration(5 * time.Second),
		Kafka: &config.KafkaChannelConfig{
			Brokers: []string{"127.0.0.1:9092"},
			Topic:   "aigw.usage.v1",
		},
	}
	rep, err := newKafkaUsageReporterWithProducer(cfg, prod, stats.NewRegistry())
	if err != nil {
		t.Fatalf("newKafkaUsageReporterWithProducer: %v", err)
	}
	defer func() { _ = rep.Close(context.Background()) }()

	u := &aigwv1.UsageReport{
		EventId:     "u-ev-1",
		RequestUuid: "req-uuid-42",
		NodeId:      "node-b",
		Identity:    &aigwv1.RequestIdentity{TeamId: "team-9"},
	}
	if err := rep.ReportUsage(u); err != nil {
		t.Fatalf("ReportUsage: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := rep.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	prod.mu.Lock()
	defer prod.mu.Unlock()
	if len(prod.records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(prod.records))
	}
	if string(prod.records[0].Key) != "req-uuid-42" {
		t.Fatalf("usage partition key=%q, want req-uuid-42", string(prod.records[0].Key))
	}
	if prod.records[0].Topic != "aigw.usage.v1" {
		t.Fatalf("usage topic=%q", prod.records[0].Topic)
	}
}

func TestBuildKafkaProducerOpts_AcksAndCompression(t *testing.T) {
	// Verify leader acks does not conflict with franz-go idempotent write defaults.
	opts, err := buildKafkaProducerOpts(&config.KafkaChannelConfig{
		Brokers:      []string{"127.0.0.1:9092"},
		Topic:        "aigw.usage.v1",
		RequiredAcks: "leader",
		Compression:  "snappy",
	}, "node-1", "usage")
	if err != nil {
		t.Fatalf("buildKafkaProducerOpts(leader): %v", err)
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatalf("kgo.NewClient(leader): %v", err)
	}
	cl.Close()

	// Verify billing default (all ISR acks + idempotent write) constructs cleanly.
	bOpts, err := buildKafkaProducerOpts(&config.KafkaChannelConfig{
		Brokers: []string{"127.0.0.1:9092"},
		Topic:   "aigw.billing.v1",
	}, "node-1", "billing")
	if err != nil {
		t.Fatalf("buildKafkaProducerOpts(billing): %v", err)
	}
	bcl, err := kgo.NewClient(bOpts...)
	if err != nil {
		t.Fatalf("kgo.NewClient(billing): %v", err)
	}
	bcl.Close()
}
