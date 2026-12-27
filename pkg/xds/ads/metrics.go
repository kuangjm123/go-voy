package ads

import "go-voy/pkg/stats"

// clientMetrics groups the Delta ADS client counters.
type clientMetrics struct {
	connected     *stats.Gauge
	reconnects    *stats.Counter
	inboxOverflow *stats.Counter
	unsolicited   *stats.Counter
	ack           *stats.Counter
	nack          *stats.Counter
	warn          *stats.Counter
	knownCount    *stats.Gauge
}

func newClientMetrics(registry *stats.Registry) *clientMetrics {
	if registry == nil {
		return nil
	}
	scope := registry.Scope("xds.")
	return &clientMetrics{
		connected:     scope.Gauge("connected"),
		reconnects:    scope.Counter("reconnect_total"),
		inboxOverflow: scope.Counter("inbox_overflow_total"),
		unsolicited:   scope.Counter("unsolicited_response_total"),
		ack:           scope.Counter("delta.ack_total"),
		nack:          scope.Counter("delta.nack_total"),
		warn:          scope.Counter("delta.warn_total"),
		knownCount:    scope.Gauge("delta.known_resources"),
	}
}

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

func (m *clientMetrics) incACK() {
	if m != nil {
		m.ack.Inc()
	}
}

func (m *clientMetrics) incNACK() {
	if m != nil {
		m.nack.Inc()
	}
}

func (m *clientMetrics) incWarn() {
	if m != nil {
		m.warn.Inc()
	}
}

func (m *clientMetrics) setKnownCount(n int) {
	if m != nil {
		m.knownCount.Set(int64(n))
	}
}
