// Package stats implements the process wide metric registry.
//
// Envoy's stats subsystem is a large component with scopes, tags, histograms
// and sinks. This package keeps the same shape (registry -> scope -> metric)
// while remaining dependency free. Metrics are thread safe and can be
// exported by the admin server.
package stats

import (
	"fmt"
	"io"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

// Counter is a monotonically increasing integer.
type Counter struct {
	v atomic.Uint64
}

// Inc increments the counter by one.
func (c *Counter) Inc() { c.v.Add(1) }

// Add increments the counter by n.
func (c *Counter) Add(n uint64) { c.v.Add(n) }

// Value returns the current value.
func (c *Counter) Value() uint64 { return c.v.Load() }

// Gauge is an integer that can go up and down.
type Gauge struct {
	v atomic.Int64
}

// Inc increments the gauge by one.
func (g *Gauge) Inc() { g.v.Add(1) }

// Dec decrements the gauge by one.
func (g *Gauge) Dec() { g.v.Add(-1) }

// Add adds n to the gauge.
func (g *Gauge) Add(n int64) { g.v.Add(n) }

// Set replaces the gauge value.
func (g *Gauge) Set(n int64) { g.v.Store(n) }

// Value returns the current value.
func (g *Gauge) Value() int64 { return g.v.Load() }

// defaultHistBuckets covers typical latency / TTFT / TPOT ranges in ms.
var defaultHistBuckets = []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000}

// HistogramBucket is one cumulative Prometheus-style upper-bound bucket.
type HistogramBucket struct {
	LE    float64 `json:"le"`
	Count uint64  `json:"count"`
}

// HistogramSnapshot is a point in time view of a histogram.
type HistogramSnapshot struct {
	Count   uint64            `json:"count"`
	Sum     float64           `json:"sum"`
	Min     float64           `json:"min"`
	Max     float64           `json:"max"`
	Buckets []HistogramBucket `json:"buckets,omitempty"`
}

// Histogram records a distribution with constant memory and cumulative buckets.
type Histogram struct {
	mu      sync.Mutex
	count   uint64
	sum     float64
	min     float64
	max     float64
	bounds  []float64
	buckets []uint64
}

func newHistogram() *Histogram {
	return &Histogram{
		bounds:  defaultHistBuckets,
		buckets: make([]uint64, len(defaultHistBuckets)),
	}
}

// Observe records v.
func (h *Histogram) Observe(v float64) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.count == 0 || v < h.min {
		h.min = v
	}
	if h.count == 0 || v > h.max {
		h.max = v
	}
	h.count++
	h.sum += v
	if len(h.bounds) == 0 {
		h.bounds = defaultHistBuckets
		h.buckets = make([]uint64, len(defaultHistBuckets))
	}
	for i, b := range h.bounds {
		if v <= b {
			h.buckets[i]++
		}
	}
}

// Snapshot returns the current aggregate including cumulative buckets.
func (h *Histogram) Snapshot() HistogramSnapshot {
	h.mu.Lock()
	defer h.mu.Unlock()
	var buckets []HistogramBucket
	if len(h.bounds) > 0 {
		buckets = make([]HistogramBucket, len(h.bounds))
		for i, b := range h.bounds {
			buckets[i] = HistogramBucket{LE: b, Count: h.buckets[i]}
		}
	}
	return HistogramSnapshot{Count: h.count, Sum: h.sum, Min: h.min, Max: h.max, Buckets: buckets}
}

// Metric is the admin friendly representation of one metric.
type Metric struct {
	Name  string             `json:"name"`
	Type  string             `json:"type"`
	Value float64            `json:"value,omitempty"`
	Hist  *HistogramSnapshot `json:"histogram,omitempty"`
}

// Registry owns all metrics in the process.
type Registry struct {
	mu         sync.RWMutex
	counters   map[string]*Counter
	gauges     map[string]*Gauge
	histograms map[string]*Histogram
}

// NewRegistry creates an empty registry.
func NewRegistry() *Registry {
	return &Registry{
		counters:   make(map[string]*Counter),
		gauges:     make(map[string]*Gauge),
		histograms: make(map[string]*Histogram),
	}
}

// Counter returns (and lazily creates) the named counter.
func (r *Registry) Counter(name string) *Counter {
	r.mu.RLock()
	if c, ok := r.counters[name]; ok {
		r.mu.RUnlock()
		return c
	}
	r.mu.RUnlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	if c, ok := r.counters[name]; ok {
		return c
	}
	c := &Counter{}
	r.counters[name] = c
	return c
}

// Gauge returns (and lazily creates) the named gauge.
func (r *Registry) Gauge(name string) *Gauge {
	r.mu.RLock()
	if g, ok := r.gauges[name]; ok {
		r.mu.RUnlock()
		return g
	}
	r.mu.RUnlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	if g, ok := r.gauges[name]; ok {
		return g
	}
	g := &Gauge{}
	r.gauges[name] = g
	return g
}

// Histogram returns (and lazily creates) the named histogram.
func (r *Registry) Histogram(name string) *Histogram {
	r.mu.RLock()
	if h, ok := r.histograms[name]; ok {
		r.mu.RUnlock()
		return h
	}
	r.mu.RUnlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	if h, ok := r.histograms[name]; ok {
		return h
	}
	h := newHistogram()
	r.histograms[name] = h
	return h
}

// Scope is a metric namespace with a trailing dot prefix.
type Scope struct {
	registry *Registry
	prefix   string
}

// Scope returns a child scope. The name is appended verbatim; callers normally
// include a trailing dot, e.g. registry.Scope("cluster.").Scope(name+".").
func (r *Registry) Scope(prefix string) *Scope {
	return &Scope{registry: r, prefix: prefix}
}

// Prefix returns the full prefix of the scope.
func (s *Scope) Prefix() string { return s.prefix }

// Scope returns a nested scope.
func (s *Scope) Scope(prefix string) *Scope {
	return &Scope{registry: s.registry, prefix: s.prefix + prefix}
}

// Counter returns a counter in this scope.
func (s *Scope) Counter(name string) *Counter { return s.registry.Counter(s.prefix + name) }

// Gauge returns a gauge in this scope.
func (s *Scope) Gauge(name string) *Gauge { return s.registry.Gauge(s.prefix + name) }

// Histogram returns a histogram in this scope.
func (s *Scope) Histogram(name string) *Histogram { return s.registry.Histogram(s.prefix + name) }

// Snapshot returns all metrics sorted by name.
func (r *Registry) Snapshot() []Metric {
	r.mu.RLock()
	defer r.mu.RUnlock()

	out := make([]Metric, 0, len(r.counters)+len(r.gauges)+len(r.histograms))
	for name, c := range r.counters {
		out = append(out, Metric{Name: name, Type: "counter", Value: float64(c.Value())})
	}
	for name, g := range r.gauges {
		out = append(out, Metric{Name: name, Type: "gauge", Value: float64(g.Value())})
	}
	for name, h := range r.histograms {
		snap := h.Snapshot()
		out = append(out, Metric{Name: name, Type: "histogram", Hist: &snap})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// WritePrometheus writes all registered metrics in valid Prometheus text
// exposition format (version 0.0.4).
func (r *Registry) WritePrometheus(w io.Writer) {
	if r == nil || w == nil {
		return
	}
	metrics := r.Snapshot()
	for _, m := range metrics {
		promName := sanitizePrometheusName(m.Name)
		switch m.Type {
		case "counter":
			_, _ = fmt.Fprintf(w, "# TYPE %s counter\n%s %g\n", promName, promName, m.Value)
		case "gauge":
			_, _ = fmt.Fprintf(w, "# TYPE %s gauge\n%s %g\n", promName, promName, m.Value)
		case "histogram":
			if m.Hist == nil {
				continue
			}
			_, _ = fmt.Fprintf(w, "# TYPE %s histogram\n", promName)
			for _, b := range m.Hist.Buckets {
				_, _ = fmt.Fprintf(w, "%s_bucket{le=\"%g\"} %d\n", promName, b.LE, b.Count)
			}
			_, _ = fmt.Fprintf(w, "%s_bucket{le=\"+Inf\"} %d\n", promName, m.Hist.Count)
			_, _ = fmt.Fprintf(w, "%s_sum %g\n", promName, m.Hist.Sum)
			_, _ = fmt.Fprintf(w, "%s_count %d\n", promName, m.Hist.Count)
		}
	}
}

func sanitizePrometheusName(name string) string {
	var b strings.Builder
	b.Grow(len(name))
	for i, r := range name {
		valid := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r == '_' || (i > 0 && r >= '0' && r <= '9')
		if valid {
			b.WriteRune(r)
		} else if i == 0 && r >= '0' && r <= '9' {
			b.WriteByte('_')
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "metric"
	}
	return b.String()
}
