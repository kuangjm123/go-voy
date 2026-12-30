package aigw

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go-voy/pkg/stats"
)

// Metrics holds low-cardinality AI Gateway counters and gauges.
type Metrics struct {
	scope             *stats.Scope
	ActiveRequests    *stats.Gauge
	QuotaRejected     *stats.Counter
	QuotaSoftLimit    *stats.Counter
	UpstreamTTFB      *stats.Histogram
	UpstreamTTFT      *stats.Histogram
	UpstreamTPOT      *stats.Histogram
	StreamActive      *stats.Gauge
	StreamCancelTotal *stats.Counter
}

// NewMetrics creates M2/M3/M5 AI Gateway metrics under the aigw.* scope.
func NewMetrics(registry *stats.Registry) *Metrics {
	if registry == nil {
		return nil
	}
	scope := registry.Scope("aigw.")
	return &Metrics{
		scope:             scope,
		ActiveRequests:    scope.Gauge("active_requests"),
		QuotaRejected:     scope.Counter("quota_rejected_total"),
		QuotaSoftLimit:    scope.Counter("quota_soft_limit_total"),
		UpstreamTTFB:      scope.Histogram("upstream_ttfb"),
		UpstreamTTFT:      scope.Histogram("gen_ai_server_time_to_first_token_ms"),
		UpstreamTPOT:      scope.Histogram("gen_ai_server_time_per_output_token_ms"),
		StreamActive:      scope.Gauge("stream_active"),
		StreamCancelTotal: scope.Counter("stream_cancel_total"),
	}
}

// ObserveTTFB records upstream time-to-first-byte in milliseconds.
func (m *Metrics) ObserveTTFB(d time.Duration) {
	if m == nil || m.UpstreamTTFB == nil || d <= 0 {
		return
	}
	m.UpstreamTTFB.Observe(float64(d.Microseconds()) / 1000.0)
}

// ObserveTTFT records time-to-first-content-token in milliseconds.
func (m *Metrics) ObserveTTFT(d time.Duration) {
	if m == nil || m.UpstreamTTFT == nil || d <= 0 {
		return
	}
	m.UpstreamTTFT.Observe(float64(d.Microseconds()) / 1000.0)
}

// ObserveTPOT records time-per-output-token in milliseconds.
func (m *Metrics) ObserveTPOT(d time.Duration) {
	if m == nil || m.UpstreamTPOT == nil || d <= 0 {
		return
	}
	m.UpstreamTPOT.Observe(float64(d.Microseconds()) / 1000.0)
}

// RecordStreamCancel increments aigw.stream_cancel_total.
func (m *Metrics) RecordStreamCancel() {
	if m == nil || m.StreamCancelTotal == nil {
		return
	}
	m.StreamCancelTotal.Inc()
}

// RecordAuthFailure increments aigw.auth_failure_total.<reason>.
func (m *Metrics) RecordAuthFailure(reason string) {
	if m == nil {
		return
	}
	m.scope.Counter("auth_failure_total." + sanitizeLabel(reason)).Inc()
}

// RecordRateLimitedLayer increments aigw.rate_limited_total.<layer>.
func (m *Metrics) RecordRateLimitedLayer(layer string) {
	if m == nil {
		return
	}
	m.scope.Counter("rate_limited_total." + sanitizeLabel(layer)).Inc()
}

// RecordShadowBreach increments aigw.policy_shadow_breach_total.<policy>.
func (m *Metrics) RecordShadowBreach(policyName string) {
	if m == nil {
		return
	}
	m.scope.Counter("policy_shadow_breach_total." + sanitizeLabel(policyName)).Inc()
}

// RecordQuotaRejected increments aigw.quota_rejected_total.
func (m *Metrics) RecordQuotaRejected() {
	if m == nil {
		return
	}
	m.QuotaRejected.Inc()
}

// RecordQuotaSoftLimit increments aigw.quota_soft_limit_total.
func (m *Metrics) RecordQuotaSoftLimit() {
	if m == nil {
		return
	}
	m.QuotaSoftLimit.Inc()
}

// RecordProviderRequest increments aigw.provider_request_total.<provider>.<result>.
func (m *Metrics) RecordProviderRequest(provider string, statusCode int, err error) {
	if m == nil {
		return
	}
	result := classifyResult(statusCode, err)
	m.scope.Counter(fmt.Sprintf("provider_request_total.%s.%s", sanitizeLabel(provider), result)).Inc()
}

// RecordFallback increments aigw.fallback_total.<from>.<to>.<reason>.
func (m *Metrics) RecordFallback(fromProvider, toProvider, reason string) {
	if m == nil {
		return
	}
	m.scope.Counter(fmt.Sprintf("fallback_total.%s.%s.%s",
		sanitizeLabel(fromProvider), sanitizeLabel(toProvider), sanitizeLabel(reason))).Inc()
}

func classifyResult(statusCode int, err error) string {
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return "canceled"
		}
		return "error"
	}
	switch {
	case statusCode == 429:
		return "429"
	case statusCode >= 200 && statusCode < 300:
		return "2xx"
	case statusCode >= 400 && statusCode < 500:
		return "4xx"
	case statusCode >= 500:
		return "5xx"
	default:
		return "other"
	}
}

func sanitizeLabel(s string) string {
	if s == "" {
		return "unknown"
	}
	var b strings.Builder
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_':
			b.WriteRune(r)
		default:
			b.WriteRune('_')
		}
	}
	return b.String()
}
