package report

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
	"google.golang.org/protobuf/proto"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/config"
	"go-voy/pkg/stats"
)

const (
	// HeaderEventID carries the globally unique idempotency key on Kafka records.
	HeaderEventID = "x-aigw-event-id"
	// HeaderRequestUUID correlates UsageReport and BillingEvent across topics.
	HeaderRequestUUID = "x-aigw-request-uuid"
	// HeaderNodeID identifies the emitting data-plane node.
	HeaderNodeID = "x-aigw-node-id"
	// HeaderTeamID identifies the tenant team for downstream routing/filtering.
	HeaderTeamID = "x-aigw-team-id"
	// HeaderEventType identifies BillingEventType on billing records.
	HeaderEventType = "x-aigw-event-type"
	// HeaderContentType declares the wire encoding of the record value.
	HeaderContentType = "x-aigw-content-type"
	// HeaderSchemaVersion declares the proto schema version.
	HeaderSchemaVersion = "x-aigw-schema-version"
)

type kafkaProducer interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
	Close()
}

type kafkaUsageReporter struct {
	producer kafkaProducer
	worker   *batchWorker
}

type kafkaBillingReporter struct {
	producer kafkaProducer
	worker   *batchWorker
}

// NewKafkaUsageReporter creates a durable FileOutbox-backed Kafka UsageReporter.
func NewKafkaUsageReporter(cfg *config.ReportChannelConfig, nodeID string, registry *stats.Registry) (UsageReporter, error) {
	if cfg == nil {
		return NoopUsageReporter{}, nil
	}
	if cfg.Kafka == nil {
		return nil, fmt.Errorf("report.usage: kafka config is required")
	}
	opts, err := buildKafkaProducerOpts(cfg.Kafka, nodeID, "usage")
	if err != nil {
		return nil, fmt.Errorf("report.usage: %w", err)
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("report.usage: kafka client: %w", err)
	}
	rep, err := newKafkaUsageReporterWithProducer(cfg, cl, registry)
	if err != nil {
		cl.Close()
		return nil, err
	}
	return rep, nil
}

func newKafkaUsageReporterWithProducer(cfg *config.ReportChannelConfig, prod kafkaProducer, registry *stats.Registry) (UsageReporter, error) {
	dir := cfg.OutboxDir
	if dir == "" {
		var err error
		dir, err = os.MkdirTemp("", "govoy-usage-outbox-*")
		if err != nil {
			return nil, err
		}
	}
	ob, err := OpenOutbox(dir, OutboxConfig{
		MaxBytes: cfg.MaxOutboxBytes,
		MaxItems: cfg.MaxQueueItems,
	})
	if err != nil {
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
	topic := cfg.Kafka.Topic
	var produceErrs *stats.Counter
	if registry != nil {
		produceErrs = registry.Scope("report.").Counter("kafka_produce_error_total.usage")
	}

	sender := func(ctx context.Context, records []OutboxRecord) (*aigwv1.Ack, error) {
		ack := &aigwv1.Ack{}
		kRecs := make([]*kgo.Record, 0, len(records))
		eventIDs := make([]string, 0, len(records))

		for _, r := range records {
			var rep aigwv1.UsageReport
			if err := proto.Unmarshal(r.Payload, &rep); err != nil {
				ack.Rejected = append(ack.Rejected, &aigwv1.Rejection{
					EventId:   r.EventID,
					Reason:    "invalid protobuf payload",
					Retryable: false,
				})
				continue
			}
			teamID := ""
			if rep.GetIdentity() != nil {
				teamID = rep.GetIdentity().GetTeamId()
			}
			kRecs = append(kRecs, &kgo.Record{
				Topic: topic,
				Key:   []byte(rep.GetRequestUuid()),
				Value: r.Payload,
				Headers: []kgo.RecordHeader{
					{Key: HeaderEventID, Value: []byte(rep.GetEventId())},
					{Key: HeaderRequestUUID, Value: []byte(rep.GetRequestUuid())},
					{Key: HeaderNodeID, Value: []byte(rep.GetNodeId())},
					{Key: HeaderTeamID, Value: []byte(teamID)},
					{Key: HeaderContentType, Value: []byte("application/x-protobuf")},
					{Key: HeaderSchemaVersion, Value: []byte("v1")},
				},
			})
			eventIDs = append(eventIDs, r.EventID)
		}

		if len(kRecs) == 0 {
			return ack, nil
		}
		results := prod.ProduceSync(ctx, kRecs...)
		for i, res := range results {
			if res.Err != nil {
				if produceErrs != nil {
					produceErrs.Inc()
				}
				ack.Rejected = append(ack.Rejected, &aigwv1.Rejection{
					EventId:   eventIDs[i],
					Reason:    res.Err.Error(),
					Retryable: true,
				})
				continue
			}
			ack.Accepted++
		}
		return ack, nil
	}

	w := newBatchWorker(workerConfig{
		Channel:        "usage",
		BatchSize:      batchSize,
		FlushInterval:  flushInterval,
		RequestTimeout: cfg.RequestTimeout.Std(),
		WarnOnDrop:     false,
	}, ob, sender, newChannelMetrics(registry, "usage"))

	return &kafkaUsageReporter{producer: prod, worker: w}, nil
}

func (r *kafkaUsageReporter) ReportUsage(ev *aigwv1.UsageReport) error {
	if ev == nil {
		return nil
	}
	b, err := proto.Marshal(ev)
	if err != nil {
		return err
	}
	return r.worker.enqueue(ev.GetEventId(), b)
}

func (r *kafkaUsageReporter) Flush(ctx context.Context) error { return r.worker.flush(ctx) }
func (r *kafkaUsageReporter) Status() ChannelStatus           { return r.worker.status() }
func (r *kafkaUsageReporter) Close(ctx context.Context) error {
	err := r.worker.close(ctx)
	r.producer.Close()
	return err
}

// NewKafkaBillingReporter creates a durable FileOutbox-backed Kafka BillingReporter.
// Partition key is reservation_id so RESERVE and SETTLE/RELEASE/UNKNOWN land in
// the same partition in order.
func NewKafkaBillingReporter(cfg *config.ReportChannelConfig, nodeID string, registry *stats.Registry) (BillingReporter, error) {
	if cfg == nil {
		return NoopBillingReporter{}, nil
	}
	if cfg.Kafka == nil {
		return nil, fmt.Errorf("report.billing: kafka config is required")
	}
	opts, err := buildKafkaProducerOpts(cfg.Kafka, nodeID, "billing")
	if err != nil {
		return nil, fmt.Errorf("report.billing: %w", err)
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("report.billing: kafka client: %w", err)
	}
	rep, err := newKafkaBillingReporterWithProducer(cfg, cl, registry)
	if err != nil {
		cl.Close()
		return nil, err
	}
	return rep, nil
}

func newKafkaBillingReporterWithProducer(cfg *config.ReportChannelConfig, prod kafkaProducer, registry *stats.Registry) (BillingReporter, error) {
	ob, err := OpenOutbox(cfg.OutboxDir, OutboxConfig{
		MaxBytes:    cfg.MaxOutboxBytes,
		MaxItems:    cfg.MaxQueueItems,
		SyncOnWrite: true,
	})
	if err != nil {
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
	topic := cfg.Kafka.Topic
	var produceErrs *stats.Counter
	if registry != nil {
		produceErrs = registry.Scope("report.").Counter("kafka_produce_error_total.billing")
	}

	sender := func(ctx context.Context, records []OutboxRecord) (*aigwv1.Ack, error) {
		ack := &aigwv1.Ack{}
		kRecs := make([]*kgo.Record, 0, len(records))
		eventIDs := make([]string, 0, len(records))

		for _, r := range records {
			var ev aigwv1.BillingEvent
			if err := proto.Unmarshal(r.Payload, &ev); err != nil {
				ack.Rejected = append(ack.Rejected, &aigwv1.Rejection{
					EventId:   r.EventID,
					Reason:    "invalid protobuf payload",
					Retryable: false,
				})
				continue
			}
			teamID := ""
			if ev.GetIdentity() != nil {
				teamID = ev.GetIdentity().GetTeamId()
			}
			kRecs = append(kRecs, &kgo.Record{
				Topic: topic,
				Key:   []byte(ev.GetReservationId()),
				Value: r.Payload,
				Headers: []kgo.RecordHeader{
					{Key: HeaderEventID, Value: []byte(ev.GetEventId())},
					{Key: HeaderRequestUUID, Value: []byte(ev.GetRequestUuid())},
					{Key: HeaderNodeID, Value: []byte(ev.GetNodeId())},
					{Key: HeaderTeamID, Value: []byte(teamID)},
					{Key: HeaderEventType, Value: []byte(ev.GetEventType().String())},
					{Key: HeaderContentType, Value: []byte("application/x-protobuf")},
					{Key: HeaderSchemaVersion, Value: []byte("v1")},
				},
			})
			eventIDs = append(eventIDs, r.EventID)
		}

		if len(kRecs) == 0 {
			return ack, nil
		}
		results := prod.ProduceSync(ctx, kRecs...)
		for i, res := range results {
			if res.Err != nil {
				if produceErrs != nil {
					produceErrs.Inc()
				}
				ack.Rejected = append(ack.Rejected, &aigwv1.Rejection{
					EventId:   eventIDs[i],
					Reason:    res.Err.Error(),
					Retryable: true,
				})
				continue
			}
			ack.Accepted++
		}
		return ack, nil
	}

	w := newBatchWorker(workerConfig{
		Channel:        "billing",
		BatchSize:      batchSize,
		FlushInterval:  flushInterval,
		RequestTimeout: cfg.RequestTimeout.Std(),
		WarnOnDrop:     true,
	}, ob, sender, newChannelMetrics(registry, "billing"))

	return &kafkaBillingReporter{producer: prod, worker: w}, nil
}

func (r *kafkaBillingReporter) PublishBilling(ev *aigwv1.BillingEvent) error {
	if ev == nil {
		return nil
	}
	b, err := proto.Marshal(ev)
	if err != nil {
		return err
	}
	return r.worker.enqueue(ev.GetEventId(), b)
}

func (r *kafkaBillingReporter) Flush(ctx context.Context) error { return r.worker.flush(ctx) }
func (r *kafkaBillingReporter) Status() ChannelStatus           { return r.worker.status() }
func (r *kafkaBillingReporter) Close(ctx context.Context) error {
	err := r.worker.close(ctx)
	r.producer.Close()
	return err
}

func buildKafkaProducerOpts(cfg *config.KafkaChannelConfig, nodeID, channel string) ([]kgo.Opt, error) {
	if cfg == nil || len(cfg.Brokers) == 0 {
		return nil, fmt.Errorf("kafka brokers are required")
	}
	clientID := strings.TrimSpace(cfg.ClientID)
	if clientID == "" {
		if nodeID != "" {
			clientID = fmt.Sprintf("govoy-%s-%s", nodeID, channel)
		} else {
			clientID = "govoy-" + channel
		}
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(clientID),
		kgo.ProducerBatchCompression(parseCompression(cfg.Compression)),
	}

	acks := strings.ToLower(strings.TrimSpace(cfg.RequiredAcks))
	if acks == "" {
		if channel == "billing" {
			acks = "all"
		} else {
			acks = "leader"
		}
	}
	switch acks {
	case "all":
		opts = append(opts, kgo.RequiredAcks(kgo.AllISRAcks()))
	case "leader":
		opts = append(opts, kgo.RequiredAcks(kgo.LeaderAck()), kgo.DisableIdempotentWrite())
	case "none":
		opts = append(opts, kgo.RequiredAcks(kgo.NoAck()), kgo.DisableIdempotentWrite())
	default:
		return nil, fmt.Errorf("unsupported required_acks %q", cfg.RequiredAcks)
	}

	if cfg.TLS != nil && cfg.TLS.Enabled {
		tlsCfg, err := buildKafkaTLSConfig(cfg.TLS)
		if err != nil {
			return nil, err
		}
		opts = append(opts, kgo.DialTLSConfig(tlsCfg))
	}

	if cfg.SASL != nil && strings.TrimSpace(cfg.SASL.Mechanism) != "" {
		mech, err := buildKafkaSASLMechanism(cfg.SASL)
		if err != nil {
			return nil, err
		}
		opts = append(opts, kgo.SASL(mech))
	}

	return opts, nil
}

func parseCompression(c string) kgo.CompressionCodec {
	switch strings.ToLower(strings.TrimSpace(c)) {
	case "lz4":
		return kgo.Lz4Compression()
	case "gzip":
		return kgo.GzipCompression()
	case "none":
		return kgo.NoCompression()
	default:
		return kgo.SnappyCompression()
	}
}

func buildKafkaTLSConfig(cfg *config.KafkaTLSConfig) (*tls.Config, error) {
	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: cfg.InsecureSkipVerify,
	}
	if cfg.CAFile != "" {
		caBytes, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read kafka ca_file %q: %w", cfg.CAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caBytes) {
			return nil, fmt.Errorf("invalid PEM in kafka ca_file %q", cfg.CAFile)
		}
		tlsCfg.RootCAs = pool
	}
	if cfg.CertFile != "" || cfg.KeyFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("load kafka client keypair: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	return tlsCfg, nil
}

func buildKafkaSASLMechanism(cfg *config.KafkaSASLConfig) (sasl.Mechanism, error) {
	user := os.Getenv(cfg.SASLUsernameEnv())
	pass := os.Getenv(cfg.SASLPasswordEnv())
	switch strings.ToUpper(strings.TrimSpace(cfg.Mechanism)) {
	case "PLAIN":
		return plain.Auth{User: user, Pass: pass}.AsMechanism(), nil
	case "SCRAM-SHA-256":
		return scram.Auth{User: user, Pass: pass}.AsSha256Mechanism(), nil
	case "SCRAM-SHA-512":
		return scram.Auth{User: user, Pass: pass}.AsSha512Mechanism(), nil
	default:
		return nil, fmt.Errorf("unsupported kafka sasl mechanism %q", cfg.Mechanism)
	}
}
