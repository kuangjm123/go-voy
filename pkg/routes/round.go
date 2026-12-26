package routes

import (
	"math"
	"sync"
)

type roundState struct {
	cur map[string]int
}

var (
	roundMu sync.Mutex
	rounds  = make(map[string]*roundState)
)

// weightTenths converts a float weight (>= 0.1, 0.1 precision) to an integer
// scaled by 10, clamped to at least 1.
func weightTenths(w float64) int {
	if w <= 0 || math.IsNaN(w) || math.IsInf(w, 0) {
		return 10
	}
	n := int(math.Round(w * 10))
	if n < 1 {
		return 1
	}
	return n
}

// orderWeighted implements NGINX Smooth Weighted Round-Robin (SWRR) with
// 0.1-precision decimal weights (scaled by 10). Only non-resting seats
// participate in the SWRR balance step; resting seats are appended afterward.
// When pool is marked with Peek, state is cloned and never mutated.
func orderWeighted(pool string, seats []Seat) []int {
	n := len(seats)
	if n <= 1 {
		return identityOrder(n)
	}
	peeking := IsPeek(pool)
	rawPool := Unpeek(pool)

	var active []int
	var resting []int
	for i, s := range seats {
		if s.Resting || s.Spent {
			resting = append(resting, i)
		} else {
			active = append(active, i)
		}
	}
	if len(active) <= 1 {
		out := make([]int, 0, n)
		out = append(out, active...)
		out = append(out, resting...)
		return out
	}

	roundMu.Lock()
	defer roundMu.Unlock()

	st, ok := rounds[rawPool]
	var cur map[string]int
	if peeking {
		cur = make(map[string]int, len(active))
		if ok {
			for k, v := range st.cur {
				cur[k] = v
			}
		}
	} else {
		if !ok {
			st = &roundState{cur: make(map[string]int, len(active))}
			rounds[rawPool] = st
		}
		cur = st.cur
	}

	// Select full smooth weighted ordering by running one SWRR step for the primary
	// and ordering remaining active seats by descending current weight (with stable tiebreak).
	total := 0
	bestPos := 0
	bestVal := math.MinInt
	for pos, idx := range active {
		k := seatKey(seats[idx], idx)
		w := weightTenths(seats[idx].Weight)
		total += w
		v := cur[k] + w
		cur[k] = v
		if pos == 0 || v > bestVal {
			bestVal = v
			bestPos = pos
		}
	}
	bestIdx := active[bestPos]
	bestKey := seatKey(seats[bestIdx], bestIdx)
	cur[bestKey] -= total

	// Prune stale keys from non-peeking state if pool shrank dramatically.
	if !peeking && len(cur) > len(seats)*4 && len(cur) > 64 {
		present := make(map[string]struct{}, len(seats))
		for i := range seats {
			present[seatKey(seats[i], i)] = struct{}{}
		}
		for k := range cur {
			if _, ok := present[k]; !ok {
				delete(cur, k)
			}
		}
	}

	out := make([]int, 0, n)
	out = append(out, bestIdx)
	for pos, idx := range active {
		if pos != bestPos {
			out = append(out, idx)
		}
	}
	out = append(out, resting...)
	return out
}

// MoveRound transfers the SWRR credit deduction from the strategy-picked seat
// to the affinity-kept seat so new sessions compensate and preserve configured
// traffic weights over time.
func MoveRound(pool, pickedKey, keptKey string) {
	if pickedKey == "" || keptKey == "" || pickedKey == keptKey || IsPeek(pool) {
		return
	}
	rawPool := Unpeek(pool)
	roundMu.Lock()
	defer roundMu.Unlock()
	st, ok := rounds[rawPool]
	if !ok {
		return
	}
	// Estimate pool total weight from the delta applied to pickedKey or shift by 10 if unknown;
	// more precisely, MoveRoundShift accepts totalWeight when available, and MoveRound shifts
	// the relative balance symmetrically so keptKey is debited instead of pickedKey.
	// Using the standard delta transfer: reverse picked's credit and charge kept.
	if _, hasPicked := st.cur[pickedKey]; hasPicked {
		// Find approximate total across tracked keys or default unit 10.
		// Exact total transfer is done by MoveRoundWithTotal when caller knows active seats.
		diff := st.cur[keptKey] - st.cur[pickedKey]
		if diff > 0 {
			st.cur[pickedKey] += diff
			st.cur[keptKey] -= diff
		} else {
			st.cur[pickedKey] += 10
			st.cur[keptKey] -= 10
		}
	}
}

// MoveRoundWithSeats performs an exact SWRR transfer from pickedKey to keptKey
// using the active seat weights from the current plan.
func MoveRoundWithSeats(pool, pickedKey, keptKey string, seats []Seat) {
	if pickedKey == "" || keptKey == "" || pickedKey == keptKey || IsPeek(pool) {
		return
	}
	rawPool := Unpeek(pool)
	total := 0
	for _, s := range seats {
		if !s.Resting && !s.Spent {
			total += weightTenths(s.Weight)
		}
	}
	if total <= 0 {
		MoveRound(pool, pickedKey, keptKey)
		return
	}
	roundMu.Lock()
	defer roundMu.Unlock()
	st, ok := rounds[rawPool]
	if !ok {
		st = &roundState{cur: make(map[string]int)}
		rounds[rawPool] = st
	}
	st.cur[pickedKey] += total
	st.cur[keptKey] -= total
}

// ResetRounds clears all SWRR state (primarily for tests).
func ResetRounds() {
	roundMu.Lock()
	rounds = make(map[string]*roundState)
	roundMu.Unlock()
}

func seatKey(s Seat, idx int) string {
	if s.Key != "" {
		return s.Key
	}
	return string(rune('#' + idx))
}
