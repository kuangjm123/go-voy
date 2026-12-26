package routes

import (
	"reflect"
	"testing"
	"time"
)

func TestApplyFailOpen(t *testing.T) {
	seats := []Seat{{Key: "a"}, {Key: "b"}, {Key: "c"}}

	panicStrat := Strategy{
		Name: "panic",
		Order: func(string, []Seat) []int {
			panic("boom")
		},
	}
	if got := Apply(panicStrat, "p", seats); !reflect.DeepEqual(got, []int{0, 1, 2}) {
		t.Fatalf("panic strategy should fail-open to identity, got %v", got)
	}

	badPerm := Strategy{
		Name: "bad",
		Order: func(string, []Seat) []int {
			return []int{0, 0, 2}
		},
	}
	if got := Apply(badPerm, "p", seats); !reflect.DeepEqual(got, []int{0, 1, 2}) {
		t.Fatalf("invalid permutation should fail-open to identity, got %v", got)
	}
}

func TestSmartStrategy(t *testing.T) {
	base := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	seats := []Seat{
		{Key: "low", Known: true, Used: 95},
		{Key: "spent", Known: true, Used: 100, Spent: true},
		{Key: "later", Known: true, Used: 20, Soon: []time.Time{base.Add(5 * time.Hour)}},
		{Key: "earlier", Known: true, Used: 30, Soon: []time.Time{base.Add(2 * time.Hour)}},
		{Key: "learns", Learns: true},
		{Key: "lead", Known: true, Used: 40, Lead: true, Soon: []time.Time{base.Add(8 * time.Hour)}},
	}
	got := ApplyByName("smart", "pool1", seats)
	// Expected: lead (4? idx 5) first due to leadFirst, then learns (4), earlier (3), later (2), low (0), spent (1)
	want := []int{5, 4, 3, 2, 0, 1}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("smart order = %v, want %v", got, want)
	}

	// Hour truncation prevents flipping when timestamps differ by only minutes inside same hour.
	seatsJitter := []Seat{
		{Key: "a", Known: true, Used: 10, Soon: []time.Time{base.Add(40 * time.Minute)}},
		{Key: "b", Known: true, Used: 10, Soon: []time.Time{base.Add(10 * time.Minute)}},
	}
	if got2 := ApplyByName("smart", "pool2", seatsJitter); !reflect.DeepEqual(got2, []int{0, 1}) {
		t.Fatalf("hour truncation should preserve original order, got %v", got2)
	}
}

func TestPace10PercentBanding(t *testing.T) {
	seats := []Seat{
		{Key: "a", Known: true, Used: 20, Pace: 9.5, Tokens: 500},
		{Key: "b", Known: true, Used: 20, Pace: 10.0, Tokens: 1000}, // band leader 10.0; 9.5 >= 9.0 -> same band, a has fewer tokens!
		{Key: "c", Known: true, Used: 20, Pace: 8.5, Tokens: 100},  // < 9.0 -> next band
	}
	got := ApplyByName("pace", "pace-pool", seats)
	want := []int{0, 1, 2}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("pace 10%% banding = %v, want %v", got, want)
	}
}

func TestDrainAndPeekZeroSideEffects(t *testing.T) {
	ResetDrains()
	seats := []Seat{
		{Key: "k1", Known: true, Used: 10},
		{Key: "k2", Known: true, Used: 20},
		{Key: "k3", Known: true, Used: 30},
	}
	// Peek must not mutate drain lock
	p1 := ApplyByName("drain", Peek("dp"), seats)
	if p1[0] != 0 {
		t.Fatalf("peek drain expected 0, got %v", p1)
	}
	// Real call locks k1
	r1 := ApplyByName("drain", "dp", seats)
	if r1[0] != 0 {
		t.Fatalf("drain expected 0, got %v", r1)
	}
	// Mark k1 drained -> advances to k2
	Drained("dp", "k1")
	r2 := ApplyByName("drain", "dp", seats)
	if r2[0] != 1 {
		t.Fatalf("after Drained(k1) expected 1, got %v", r2)
	}
	// Even if k1 quota refreshes (Used=0), Drain stays on k2
	seats[0].Used = 0
	r3 := ApplyByName("drain", "dp", seats)
	if r3[0] != 1 {
		t.Fatalf("drain should not bounce back to k1, got %v", r3)
	}
}

func TestWeightedSWRRAndMoveRound(t *testing.T) {
	ResetRounds()
	seats := []Seat{
		{Key: "a", Weight: 2.0},
		{Key: "b", Weight: 1.0},
	}
	counts := map[int]int{}
	for i := 0; i < 6; i++ {
		got := ApplyByName("weighted", "wp", seats)
		counts[got[0]]++
	}
	if counts[0] != 4 || counts[1] != 2 {
		t.Fatalf("SWRR 2:1 distribution mismatch: %+v", counts)
	}

	// Peek does not mutate SWRR
	before := ApplyByName("weighted", Peek("wp"), seats)
	before2 := ApplyByName("weighted", Peek("wp"), seats)
	if !reflect.DeepEqual(before, before2) {
		t.Fatalf("Peek mutated SWRR state: %v vs %v", before, before2)
	}

	// MoveRoundWithSeats shifts credit from picked to kept
	got := ApplyByName("weighted", "wp2", seats)
	picked := seats[got[0]].Key
	kept := seats[got[1]].Key
	MoveRoundWithSeats("wp2", picked, kept, seats)
	next := ApplyByName("weighted", "wp2", seats)
	if seats[next[0]].Key != picked {
		t.Fatalf("after MoveRound to %s, expected next pick to compensate %s, got %s", kept, picked, seats[next[0]].Key)
	}
}

func TestFastestAndProbeKept(t *testing.T) {
	ResetProbes()
	seats := []Seat{
		{Key: "fast1", TTFT: 200, TPS: 100}, // est = 200 + 2000 = 2200
		{Key: "fast2", TTFT: 250, TPS: 100}, // est = 2250 (within 1.1x of 2200 -> keeps idx order 0,1)
		{Key: "cold"},                       // unmeasured -> probed on 5th call
	}
	for i := 0; i < ProbeEvery-1; i++ {
		got := ApplyByName("fastest", "fp", seats)
		if got[0] != 0 {
			t.Fatalf("call %d expected fast1 (0), got %v", i+1, got)
		}
	}
	// 5th call promotes cold (idx 2)
	got5 := ApplyByName("fastest", "fp", seats)
	if got5[0] != 2 {
		t.Fatalf("5th call should probe cold seat (2), got %v", got5)
	}
	// Affinity kept fast1 -> ProbeKept rolls back so next call probes cold again!
	ProbeKept("fp")
	got6 := ApplyByName("fastest", "fp", seats)
	if got6[0] != 2 {
		t.Fatalf("after ProbeKept, next call should probe cold seat (2), got %v", got6)
	}
}

func TestCheapestFreeAndSmallFirst(t *testing.T) {
	seats := []Seat{
		{Key: "exp", Priced: true, Cost: 10.0, CacheCost: 1.0, Window: 200000},
		{Key: "mid", Priced: true, Cost: 2.0, CacheCost: 0.5, Window: 128000},
		{Key: "midBetterCache", Priced: true, Cost: 2.0, CacheCost: 0.2, Window: 32000},
		{Key: "unknown", Window: 0},
	}
	if got := ApplyByName("cheapest", "cp", seats); !reflect.DeepEqual(got, []int{2, 1, 0, 3}) {
		t.Fatalf("cheapest order = %v, want [2 1 0 3]", got)
	}
	if got := ApplyByName("small_first", "sp", seats); !reflect.DeepEqual(got, []int{2, 1, 0, 3}) {
		t.Fatalf("small_first order = %v, want [2 1 0 3]", got)
	}

	// Cross-unit guard
	mixed := []Seat{
		{Key: "sec", Priced: true, Cost: 100, Unit: "second"},
		{Key: "free", Free: true, Unit: "image"},
		{Key: "img", Priced: true, Cost: 5, Unit: "image"},
	}
	if got := ApplyByName("cheapest", "mix", mixed); !reflect.DeepEqual(got, []int{1, 0, 2}) {
		t.Fatalf("cross-unit cheapest should keep paid original order: %v", got)
	}
}

func TestRotateAndLeastUsed(t *testing.T) {
	ResetTurns()
	seats := []Seat{{Key: "a"}, {Key: "b"}, {Key: "c"}}
	if got := ApplyByName("rotate", Peek("rp"), seats); !reflect.DeepEqual(got, []int{0, 1, 2}) {
		t.Fatalf("peek rotate = %v", got)
	}
	if got := ApplyByName("rotate", "rp", seats); !reflect.DeepEqual(got, []int{0, 1, 2}) {
		t.Fatalf("rotate 1 = %v", got)
	}
	if got := ApplyByName("rotate", "rp", seats); !reflect.DeepEqual(got, []int{1, 2, 0}) {
		t.Fatalf("rotate 2 = %v", got)
	}

	luSeats := []Seat{
		{Key: "payg", Known: false},
		{Key: "sub50", Known: true, Used: 50},
		{Key: "sub20", Known: true, Used: 20},
		{Key: "learns", Learns: true},
		{Key: "low", Known: true, Used: 95},
	}
	if got := ApplyByName("least_used", "lu", luSeats); !reflect.DeepEqual(got, []int{3, 2, 1, 0, 4}) {
		t.Fatalf("least_used = %v, want [3 2 1 0 4]", got)
	}
}

func TestAllStrategiesRegistered(t *testing.T) {
	names := []string{
		"smart", "pace", "drain", "pace_drain", "least_used",
		"rotate", "weighted", "fastest", "cheapest",
		"free_first", "free_expiring", "free_cheapest",
		"small_first", "ordered", "manual",
	}
	for _, n := range names {
		if _, ok := Get(n); !ok {
			t.Fatalf("strategy %q not registered", n)
		}
	}
}
