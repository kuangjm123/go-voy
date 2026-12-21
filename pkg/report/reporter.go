// Package report implements asynchronous, at-least-once UsageReport and
// BillingEvent delivery over unary batch gRPC backed by bounded persistent
// FileOutbox queues.
package report

import (
	"context"

	"google.golang.org/grpc"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/config"
	"go-voy/pkg/stats"
)

// NewUsageReporter constructs either a gRPC or Kafka UsageReporter based on cfg.EffectiveBackend().
func NewUsageReporter(cfg *config.ReportChannelConfig, nodeID string, registry *stats.Registry, dialOpts ...grpc.DialOption) (UsageReporter, error) {
	if cfg == nil {
		return NoopUsageReporter{}, nil
	}
	if cfg.EffectiveBackend() == "kafka" {
		return NewKafkaUsageReporter(cfg, nodeID, registry)
	}
	return NewGRPCUsageReporter(cfg, registry, dialOpts...)
}

// NewBillingReporter constructs either a gRPC or Kafka BillingReporter based on cfg.EffectiveBackend().
func NewBillingReporter(cfg *config.ReportChannelConfig, nodeID string, registry *stats.Registry, dialOpts ...grpc.DialOption) (BillingReporter, error) {
	if cfg == nil {
		return NoopBillingReporter{}, nil
	}
	if cfg.EffectiveBackend() == "kafka" {
		return NewKafkaBillingReporter(cfg, nodeID, registry)
	}
	return NewGRPCBillingReporter(cfg, registry, dialOpts...)
}

// ChannelStatus is the admin-facing snapshot of one reporting channel.
type ChannelStatus struct {
	Channel           string `json:"channel"`
	Enabled           bool   `json:"enabled"`
	QueueDepth        int    `json:"queue_depth"`
	OutboxBytes       int64  `json:"outbox_bytes"`
	OldestAgeMs       int64  `json:"oldest_age_ms"`
	DroppedTotal      uint64 `json:"dropped_total"`
	RetryTotal        uint64 `json:"retry_total"`
	PermanentRejected uint64 `json:"permanent_rejected"`
}

// UsageReporter enqueues audit usage reports without blocking proxy traffic.
type UsageReporter interface {
	ReportUsage(ev *aigwv1.UsageReport) error
	Flush(ctx context.Context) error
	Close(ctx context.Context) error
	Status() ChannelStatus
}

// BillingReporter enqueues billing state-transition events into a durable outbox.
type BillingReporter interface {
	PublishBilling(ev *aigwv1.BillingEvent) error
	Flush(ctx context.Context) error
	Close(ctx context.Context) error
	Status() ChannelStatus
}

// NoopUsageReporter is used when reporting.usage is not configured.
type NoopUsageReporter struct{}

func (NoopUsageReporter) ReportUsage(*aigwv1.UsageReport) error { return nil }
func (NoopUsageReporter) Flush(context.Context) error           { return nil }
func (NoopUsageReporter) Close(context.Context) error           { return nil }
func (NoopUsageReporter) Status() ChannelStatus {
	return ChannelStatus{Channel: "usage", Enabled: false}
}

// NoopBillingReporter is used when reporting.billing is not configured.
type NoopBillingReporter struct{}

func (NoopBillingReporter) PublishBilling(*aigwv1.BillingEvent) error { return nil }
func (NoopBillingReporter) Flush(context.Context) error               { return nil }
func (NoopBillingReporter) Close(context.Context) error               { return nil }
func (NoopBillingReporter) Status() ChannelStatus {
	return ChannelStatus{Channel: "billing", Enabled: false}
}

type channelMetrics struct {
	queueDepth        *stats.Gauge
	oldestAgeMs       *stats.Gauge
	dropped           *stats.Counter
	retry             *stats.Counter
	rejectedPermanent *stats.Counter
}

func newChannelMetrics(registry *stats.Registry, channel string) *channelMetrics {
	if registry == nil {
		return nil
	}
	scope := registry.Scope("report.")
	return &channelMetrics{
		queueDepth:        scope.Gauge("queue_depth." + channel),
		oldestAgeMs:       scope.Gauge("oldest_age_ms." + channel),
		dropped:           scope.Counter("dropped_total." + channel),
		retry:             scope.Counter("retry_total." + channel),
		rejectedPermanent: scope.Counter("rejected_permanent_total." + channel),
	}
}
