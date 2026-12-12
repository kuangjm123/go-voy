package ads

import (
	"strings"

	"go-voy/pkg/stats"
	"go-voy/pkg/xds"
)

// clientMetrics groups the xDS counters. pkg/stats has no labels, so the
// resource type is folded into the metric name:
//
//	xds.envoy_config_cluster_v3_Cluster.ack_total
//
// Names stay low cardinality by construction: only subscribed types get
// metrics, and a type URL is a fixed string.
type clientMetrics struct {
	connected     *stats.Gauge
	reconnects    *stats.Counter
	inboxOverflow *stats.Counter
	unsolicited   *stats.Counter
	perType       map[xds.TypeURL]*typeMetrics
}

// typeMetrics is the per-subscription metric set.
type typeMetrics struct {
	ack          *stats.Counter
	nack         *stats.Counter
	applyFailure *stats.Counter
	warming      *stats.Gauge
}

// newClientMetrics returns nil when no registry is given: tests that do
// not assert metrics skip the allocation entirely.
func newClientMetrics(registry *stats.Registry, subs []Subscription) *clientMetrics {
	if registry == nil {
		return nil
	}
	scope := registry.Scope("xds.")
	m := &clientMetrics{
		connected:     scope.Gauge("connected"),
		reconnects:    scope.Counter("reconnect_total"),
		inboxOverflow: scope.Counter("inbox_overflow_total"),
		unsolicited:   scope.Counter("unsolicited_response_total"),
		perType:       make(map[xds.TypeURL]*typeMetrics, len(subs)),
	}
	for _, sub := range subs {
		name := sanitizeMetricType(sub.TypeURL)
		m.perType[sub.TypeURL] = &typeMetrics{
			ack:          scope.Counter(name + ".ack_total"),
			nack:         scope.Counter(name + ".nack_total"),
			applyFailure: scope.Counter(name + ".apply_failure_total"),
			warming:      scope.Gauge(name + ".warming"),
		}
	}
	return m
}

// sanitizeMetricType turns a type URL into a metric path segment. Only the
// scheme prefix is dropped: collapsing more would invite collisions
// between, say, two versions of the same resource type.
func sanitizeMetricType(typeURL xds.TypeURL) string {
	s := strings.TrimPrefix(string(typeURL), "type.googleapis.com/")
	var b strings.Builder
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			b.WriteRune(r)
		default:
			b.WriteRune('_')
		}
	}
	return b.String()
}

// The helpers below are nil-safe so call sites never branch on whether a
// registry was given.

func (m *clientMetrics) setConnected(v int64) {
	if m != nil {
		m.connected.Set(v)
	}
}

func (m *clientMetrics) incReconnect() {
	if m != nil {
		m.reconnects.Inc()
	}
}

func (m *clientMetrics) incInboxOverflow() {
	if m != nil {
		m.inboxOverflow.Inc()
	}
}

func (m *clientMetrics) incUnsolicited() {
	if m != nil {
		m.unsolicited.Inc()
	}
}

func (m *clientMetrics) incACK(typeURL xds.TypeURL) {
	if m != nil {
		m.perType[typeURL].ack.Inc()
	}
}

func (m *clientMetrics) incNACK(typeURL xds.TypeURL) {
	if m != nil {
		m.perType[typeURL].nack.Inc()
	}
}

func (m *clientMetrics) incApplyFailure(typeURL xds.TypeURL) {
	if m != nil {
		m.perType[typeURL].applyFailure.Inc()
	}
}

func (m *clientMetrics) setWarming(typeURL xds.TypeURL, warming bool) {
	if m == nil {
		return
	}
	tm, ok := m.perType[typeURL]
	if !ok {
		return
	}
	if warming {
		tm.warming.Set(1)
	} else {
		tm.warming.Set(0)
	}
}
