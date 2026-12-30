package aigw

import (
	"errors"
	"testing"
	"time"
)

func TestPhase3AIMDAndStaticRPMFallback(t *testing.T) {
	adaptive := NewAdaptiveTracker(0.2)
	sc := NewSupplyController(SupplyConfig{
		AIMDAdditiveStep:         1.0,
		AIMDMultiplicativeFactor: 0.5,
		ActiveNodes:              4,
	}, adaptive)

	cand := AttemptCandidate{
		Pool:   "pool/p1",
		Target: "t1",
		Supply: TargetSupplyLimits{
			MaxConcurrency: 10,
			MinConcurrency: 2,
			AIMDEnabled:    true,
		},
	}

	// Acquire & release with 429 -> AIMD shrinks 10 -> 5!
	rel, ok, reason := sc.AcquireAttempt(cand, "team_a", PriorityP1Normal, 0)
	if !ok {
		t.Fatalf("acquire1 failed: %s", reason)
	}
	rel(429, 0, 50*time.Millisecond, nil)
	if lim := sc.TargetAIMDLimit("pool/p1", "t1"); lim != 5 {
		t.Fatalf("AIMD limit after 429 = %d, want 5", lim)
	}

	// Another 429 -> 5 -> 2.5 -> floor(2.5)=2 (min=2)
	rel2, ok, _ := sc.AcquireAttempt(cand, "team_a", PriorityP1Normal, 0)
	if !ok {
		t.Fatal("acquire2 failed")
	}
	rel2(503, 0, 80*time.Millisecond, errors.New("upstream 503"))
	if lim := sc.TargetAIMDLimit("pool/p1", "t1"); lim != 2 {
		t.Fatalf("AIMD limit after 503 = %d, want 2", lim)
	}

	// Healthy 200 responses grow additively (+1 per 200)
	for i := 0; i < 3; i++ {
		r, ok, _ := sc.AcquireAttempt(cand, "team_a", PriorityP1Normal, 0)
		if !ok {
			t.Fatalf("healthy acquire %d failed", i)
		}
		r(200, 100, 20*time.Millisecond, nil)
	}
	if lim := sc.TargetAIMDLimit("pool/p1", "t1"); lim != 5 {
		t.Fatalf("AIMD limit after 3 healthy 200s = %d, want 5", lim)
	}

	// Local static RPM fallback scaled by active_nodes=4: StaticRPM=8 => per-node=2
	candRPM := AttemptCandidate{
		Pool:   "pool/rpm",
		Target: "t_rpm",
		Supply: TargetSupplyLimits{
			MaxConcurrency: 10,
			StaticRPM:      8,
		},
	}
	for i := 0; i < 2; i++ {
		r, ok, reason := sc.AcquireAttempt(candRPM, "team_a", PriorityP1Normal, 0)
		if !ok {
			t.Fatalf("static RPM req %d expected ok, got %s", i, reason)
		}
		r(200, 0, 10*time.Millisecond, nil)
	}
	if _, ok, reason := sc.AcquireAttempt(candRPM, "team_a", PriorityP1Normal, 0); ok || reason != "target_static_rpm" {
		t.Fatalf("3rd req expected target_static_rpm reject, got ok=%v reason=%q", ok, reason)
	}
}

func TestPhase3PriorityLoadSheddingP0CapAndSaturatedTeamFairness(t *testing.T) {
	sc := NewSupplyController(SupplyConfig{
		P2ShedUtilization:        0.70,
		P1ShedUtilization:        0.90,
		SaturationThreshold:      0.80,
		MaxTeamShareOnSaturation: 0.50,
		MaxP0CapacityShare:       0.40,
	}, nil)

	cand := AttemptCandidate{
		Pool:   "pool/shared",
		Target: "t1",
		Supply: TargetSupplyLimits{MaxConcurrency: 10},
	}
	plan := []AttemptCandidate{cand}

	// 1. Idle period (util < 80%): Team A can take 6/10 slots (60% > 50%) unrestricted!
	var rels []func(int, int64, time.Duration, error)
	for i := 0; i < 6; i++ {
		if shed, reason, _ := sc.ShouldShedPreStage2(plan, "team_a", PriorityP1Normal); shed {
			t.Fatalf("idle slot %d must not be shed, got %s", i, reason)
		}
		r, ok, reason := sc.AcquireAttempt(cand, "team_a", PriorityP1Normal, 0)
		if !ok {
			t.Fatalf("idle slot %d expected allowed, got %s", i, reason)
		}
		rels = append(rels, r)
	}

	// 2. Add 1 slot from team_b -> util = 7/10 = 70% -> P2_BATCH shed, P1 allowed!
	rb1, ok, _ := sc.AcquireAttempt(cand, "team_b", PriorityP1Normal, 0)
	if !ok {
		t.Fatal("team_b slot 7 failed")
	}
	rels = append(rels, rb1)
	if shed, reason, _ := sc.ShouldShedPreStage2(plan, "team_c", PriorityP2Batch); !shed || reason != "load_shedding_p2" {
		t.Fatalf("expected P2 shed at 70%% util, got shed=%v reason=%q", shed, reason)
	}
	if shed, _, _ := sc.ShouldShedPreStage2(plan, "team_c", PriorityP1Normal); shed {
		t.Fatalf("P1 must still be allowed at 70%% util")
	}

	// 3. Add 1 slot from team_b -> util = 8/10 = 80% (SATURATED!):
	//    Team A holds 6 >= 5 (50% cap) -> Team A shed by saturated_team_share_cap!
	//    Team C holds 0 < 5 -> Team C still allowed!
	rb2, ok, _ := sc.AcquireAttempt(cand, "team_b", PriorityP1Normal, 0)
	if !ok {
		t.Fatal("team_b slot 8 failed")
	}
	rels = append(rels, rb2)
	if shed, reason, _ := sc.ShouldShedPreStage2(plan, "team_a", PriorityP1Normal); !shed || reason != "saturated_team_share_cap" {
		t.Fatalf("expected team_a shed by saturated_team_share_cap at 80%% util, got shed=%v reason=%q", shed, reason)
	}
	if shed, reason, _ := sc.ShouldShedPreStage2(plan, "team_c", PriorityP1Normal); shed {
		t.Fatalf("expected team_c allowed at 80%% util, got shed=%s", reason)
	}

	// 4. Fill to 9/10 = 90% -> P1_NORMAL shed by load_shedding_p1, P0_CRITICAL still admitted!
	rc1, ok, _ := sc.AcquireAttempt(cand, "team_c", PriorityP1Normal, 0)
	if !ok {
		t.Fatal("team_c slot 9 failed")
	}
	rels = append(rels, rc1)
	if shed, reason, _ := sc.ShouldShedPreStage2(plan, "team_c", PriorityP1Normal); !shed || reason != "load_shedding_p1" {
		t.Fatalf("expected P1 shed at 90%% util, got shed=%v reason=%q", shed, reason)
	}
	if shed, reason, _ := sc.ShouldShedPreStage2(plan, "team_d", PriorityP0Critical); shed {
		t.Fatalf("expected P0 admitted at 90%% util, got shed=%s", reason)
	}

	// Release all and verify P0 capacity cap (40% of 10 = 4) at saturation (util >= 80%).
	for _, r := range rels {
		r(200, 0, 10*time.Millisecond, nil)
	}
	rels = nil
	for i := 0; i < 4; i++ {
		r, ok, _ := sc.AcquireAttempt(cand, "team_p0", PriorityP0Critical, 0)
		if !ok {
			t.Fatalf("p0 slot %d failed", i)
		}
		rels = append(rels, r)
	}
	for i := 0; i < 4; i++ {
		r, ok, _ := sc.AcquireAttempt(cand, "team_other", PriorityP1Normal, 0)
		if !ok {
			t.Fatalf("other slot %d failed", i)
		}
		rels = append(rels, r)
	}
	// Now util = 8/10 = 80%, p0InFlight = 4 == 40% cap -> 5th P0 request shed by p0_capacity_cap!
	if shed, reason, _ := sc.ShouldShedPreStage2(plan, "team_p0_2", PriorityP0Critical); !shed || reason != "p0_capacity_cap" {
		t.Fatalf("expected P0 shed by p0_capacity_cap, got shed=%v reason=%q", shed, reason)
	}
	for _, r := range rels {
		r(200, 0, 10*time.Millisecond, nil)
	}
}

func TestPhase3NodeOverloadGuard(t *testing.T) {
	guard := NewNodeOverloadGuard(NodeOverloadConfig{
		MaxInFlight:    2,
		MaxHeapBytes:   1000,
		MemSampleEvery: time.Nanosecond,
	})
	var fakeHeap uint64 = 500
	guard.heapReader = func() uint64 { return fakeHeap }

	r1, ok, _ := guard.TryAdmit()
	if !ok {
		t.Fatal("req1 expected admitted")
	}
	r2, ok, _ := guard.TryAdmit()
	if !ok {
		t.Fatal("req2 expected admitted")
	}
	if _, ok3, reason := guard.TryAdmit(); ok3 || reason != "max_inflight" {
		t.Fatalf("req3 expected max_inflight reject, got ok=%v reason=%q", ok3, reason)
	}
	r1()
	r2()

	// Memory watermark trip
	fakeHeap = 1500
	guard.lastSample = time.Time{}
	if _, okMem, reason := guard.TryAdmit(); okMem || reason != "memory_watermark" {
		t.Fatalf("expected memory_watermark reject, got ok=%v reason=%q", okMem, reason)
	}
}
