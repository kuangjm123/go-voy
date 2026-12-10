package hcm

import (
	"go-voy/pkg/stats"
)

type hcmStats struct {
	cxTotal  *stats.Counter
	cxActive *stats.Gauge
	rqTotal  *stats.Counter
	rqActive *stats.Gauge
	rq2xx    *stats.Counter
	rq3xx    *stats.Counter
	rq4xx    *stats.Counter
	rq5xx    *stats.Counter
	rqTime   *stats.Histogram
	rxBytes  *stats.Counter
	txBytes  *stats.Counter
}

func newHCMStats(registry *stats.Registry, statPrefix string) *hcmStats {
	scope := registry.Scope("http." + statPrefix + ".")
	return &hcmStats{
		cxTotal:  scope.Counter("downstream_cx_total"),
		cxActive: scope.Gauge("downstream_cx_active"),
		rqTotal:  scope.Counter("downstream_rq_total"),
		rqActive: scope.Gauge("downstream_rq_active"),
		rq2xx:    scope.Counter("downstream_rq_2xx"),
		rq3xx:    scope.Counter("downstream_rq_3xx"),
		rq4xx:    scope.Counter("downstream_rq_4xx"),
		rq5xx:    scope.Counter("downstream_rq_5xx"),
		rqTime:   scope.Histogram("downstream_rq_time"),
		rxBytes:  scope.Counter("downstream_cx_rx_bytes_total"),
		txBytes:  scope.Counter("downstream_cx_tx_bytes_total"),
	}
}

func (s *hcmStats) observeStatus(code int) {
	switch {
	case code >= 200 && code < 300:
		s.rq2xx.Inc()
	case code >= 300 && code < 400:
		s.rq3xx.Inc()
	case code >= 400 && code < 500:
		s.rq4xx.Inc()
	default:
		s.rq5xx.Inc()
	}
}
