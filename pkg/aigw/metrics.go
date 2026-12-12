package aigw

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"go-voy/pkg/stats"
)

// Metrics holds low-cardinality AI Gateway counters and gauges.
type Metrics struct {
	scope          *stats.Scope
	ActiveRequests *stats.Gauge
	QuotaRejected  *stats.Counter
	QuotaSoftLimit *stats.Counter
}

// NewMetrics creates M2/M3 AI Gateway metrics under the aigw.* scope.
func NewMetrics(registry *stats.Registry) *Metrics {
	if registry == nil {
		return nil
	}
	scope := registry.Scope("aigw.")
	return &Metrics{
		scope:          scope,
		ActiveRequests: scope.Gauge("active_requests"),
		QuotaRejected:  scope.Counter("quota_rejected_total"),
		QuotaSoftLimit: scope.Counter("quota_soft_limit_total"),
	}
}

// RecordAuthFailure increments aigw.auth_failure_total.<reason>.
func (m *Metrics) RecordAuthFailure(reason string) {
	if m == nil {
		return
	}
	m.scope.Counter("auth_failure_total." + sanitizeLabel(reason)).Inc()
}

// RecordRateLimited increments aigw.rate_limited_total.<scope>.
func (m *Metrics) RecordRateLimited(scope RateLimitScope) {
	if m == nil {
		return
	}
	m.scope.Counter("rate_limited_total." + sanitizeLabel(scope.String())).Inc()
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
