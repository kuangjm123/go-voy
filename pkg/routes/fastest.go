package routes

import (
	"math"
	"sort"
	"sync"
)

const (
	// ProbeEvery promotes one unmeasured/stale seat every N timed requests to prevent starvation.
	ProbeEvery = 5
	// fastestBandRatio groups seats within 1.1x of the band leader so minor jitter preserves order.
	fastestBandRatio = 1.1
	// fastestEstTokens is the reference 200-token response length used for total latency estimation.
	fastestEstTokens = 200.0
	// defaultFallbackTPS is used only if zero seats have a measured TPS.
	defaultFallbackTPS = 40.0
)

type probeState struct {
	count int
	next  int
}

var (
	probeMu sync.Mutex
	probes  = make(map[string]*probeState)
)

// orderFastest estimates 200-token completion latency:
//
//	Est = (TTFT + Upload) + 200 * 1000 / TPS
//
// Missing TPS uses the median TPS of measured seats. Seats are banded at 1.1x
// from the fastest leader so ordering stays transitive and jitter-tolerant.
// Every ProbeEvery requests, one unmeasured seat (TTFT <= 0) is promoted to
// the front for probing (unless the request is Untimed).
func orderFastest(pool string, seats []Seat) []int {
	n := len(seats)
	if n <= 1 {
		return identityOrder(n)
	}
	peeking := IsPeek(pool)
	rawPool := Unpeek(pool)

	// Collect median TPS across seats that have a valid measurement.
	var tpsVals []float64
	var unmeasured []int
	untimed := false
	for i, s := range seats {
		if s.Untimed {
			untimed = true
		}
		if s.TPS > 0 && !math.IsNaN(s.TPS) && !math.IsInf(s.TPS, 0) {
			tpsVals = append(tpsVals, s.TPS)
		}
		if s.TTFT <= 0 && !s.Resting && !s.Spent {
			unmeasured = append(unmeasured, i)
		}
	}
	medTPS := defaultFallbackTPS
	if len(tpsVals) > 0 {
		sort.Float64s(tpsVals)
		mid := len(tpsVals) / 2
		if len(tpsVals)%2 == 1 {
			medTPS = tpsVals[mid]
		} else {
			medTPS = (tpsVals[mid-1] + tpsVals[mid]) / 2.0
		}
		if medTPS <= 0 {
			medTPS = defaultFallbackTPS
		}
	}

	type timedSeat struct {
		idx      int
		measured bool
		estMs    float64
	}
	items := make([]timedSeat, n)
	for i, s := range seats {
		if s.TTFT <= 0 {
			items[i] = timedSeat{idx: i, measured: false, estMs: math.MaxFloat64}
			continue
		}
		tps := s.TPS
		if tps <= 0 {
			tps = medTPS
		}
		est := s.TTFT + maxFloat(s.Upload, 0) + (fastestEstTokens*1000.0)/tps
		items[i] = timedSeat{idx: i, measured: true, estMs: est}
	}

	// Separate measured and unmeasured; sort measured ascending, then group into 1.1x bands
	// preserving original seat index order inside each band.
	var measured []timedSeat
	var rest []int
	for _, it := range items {
		if it.measured {
			measured = append(measured, it)
		} else {
			rest = append(rest, it.idx)
		}
	}
	sort.SliceStable(measured, func(i, j int) bool {
		return measured[i].estMs < measured[j].estMs
	})

	orderedMeasured := make([]int, 0, len(measured))
	for i := 0; i < len(measured); {
		leader := measured[i].estMs
		limit := leader * fastestBandRatio
		j := i + 1
		for j < len(measured) && measured[j].estMs <= limit {
			j++
		}
		band := make([]int, j-i)
		for k := i; k < j; k++ {
			band[k-i] = measured[k].idx
		}
		sort.Ints(band) // preserve original seat order within 1.1x band
		orderedMeasured = append(orderedMeasured, band...)
		i = j
	}

	// Anti-starvation probing: every ProbeEvery timed requests, promote one unmeasured seat.
	probeIdx := -1
	if !untimed && len(unmeasured) > 0 && len(orderedMeasured) > 0 {
		probeMu.Lock()
		st, ok := probes[rawPool]
		var cnt, nxt int
		if ok {
			cnt = st.count
			nxt = st.next
		}
		cnt++
		if cnt >= ProbeEvery {
			probeIdx = unmeasured[nxt%len(unmeasured)]
			cnt = 0
			nxt++
		}
		if !peeking {
			if !ok {
				st = &probeState{}
				probes[rawPool] = st
			}
			st.count = cnt
			st.next = nxt
		}
		probeMu.Unlock()
	}

	out := make([]int, 0, n)
	if probeIdx >= 0 {
		out = append(out, probeIdx)
	}
	for _, idx := range orderedMeasured {
		if idx != probeIdx {
			out = append(out, idx)
		}
	}
	for _, idx := range rest {
		if idx != probeIdx {
			out = append(out, idx)
		}
	}
	return out
}

// ProbeKept rolls back a Fastest probe trigger when session affinity keeps the
// previous seat so the next unpinned request still gets the probe slot.
func ProbeKept(pool string) {
	if IsPeek(pool) {
		return
	}
	rawPool := Unpeek(pool)
	probeMu.Lock()
	defer probeMu.Unlock()
	st, ok := probes[rawPool]
	if !ok {
		return
	}
	if st.count == 0 && st.next > 0 {
		st.count = ProbeEvery - 1
		st.next--
	} else if st.count > 0 {
		st.count--
	}
}

// ResetProbes clears Fastest probing state (primarily for tests).
func ResetProbes() {
	probeMu.Lock()
	probes = make(map[string]*probeState)
	probeMu.Unlock()
}

func maxFloat(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}
