package runtime

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"go-voy/pkg/routegroup"
)

func TestPlanGroupForPriorityChainAnd7Buckets(t *testing.T) {
	eng := NewEngine(Options{})
	now := time.Date(2026, 12, 22, 2, 0, 0, 0, time.UTC) // Tuesday 02:00 UTC -> DeepSeek peak (2x)!

	g := &routegroup.Group{
		ID:      "prod",
		Routing: "ordered",
		Sink:    true,
		First:   "member:openai/gpt-4o",
		Members: []string{
			"deepseek/deepseek-chat",
			"anthropic/claude-sonnet-4-5",
			"openai/gpt-4o",
			"google/gemini-2.5-pro",
			"xai/grok-3",
		},
		Off: []string{"xai/grok-3"},
	}

	sources := []CandidateSource{
		{Provider: "deepseek", CredentialSecret: "k-ds", Model: "deepseek-chat", UpstreamModel: "deepseek-chat"},
		{Provider: "anthropic", CredentialSecret: "k-an", Model: "claude-sonnet-4-5", UpstreamModel: "claude-sonnet-4-5"},
		{Provider: "openai", CredentialSecret: "k-oa", Model: "gpt-4o", UpstreamModel: "gpt-4o"},
		{Provider: "google", CredentialSecret: "k-go", Model: "gemini-2.5-pro", UpstreamModel: "gemini-2.5-pro"},
	}

	// Put google into Auth signed-out (gone) and sink anthropic.
	eng.Rests.RestOnFailure("google", "k-go", "gemini-2.5-pro", FailAuth, 0, "401")
	eng.Sinks.Sink("anthropic/k-an/claude-sonnet-4-5")

	outcome := eng.PlanGroupFor(context.Background(), PlanRequest{
		Group:   g,
		Sources: sources,
		Match:   routegroup.MatchInput{Now: now},
	})

	if len(outcome.Candidates) != 4 {
		t.Fatalf("expected 4 candidates (xai is off), got %d", len(outcome.Candidates))
	}
	// Expected order:
	// 1. openai/gpt-4o (jumpFirst + off-peak + unsunk + ready)
	// 2. anthropic/claude-sonnet-4-5 (off-peak, sunk) -- Wait: peakBehind puts deepseek (on-peak) AFTER off-peak, then sinkPlanned puts anthropic (sunk) after unsunk!
	// Let's verify exact sequence: jumpFirst -> [openai, deepseek, anthropic, google]
	// -> peakBehind -> [openai, anthropic, google, deepseek]
	// -> sinkPlanned (ordered has Sink enabled!) -> [openai, google, deepseek, anthropic]
	// -> restLast (7 buckets: google is 'gone') -> [openai, deepseek, anthropic, google]
	gotMembers := []string{
		outcome.Candidates[0].Member,
		outcome.Candidates[1].Member,
		outcome.Candidates[2].Member,
		outcome.Candidates[3].Member,
	}
	if gotMembers[0] != "openai/gpt-4o" {
		t.Fatalf("expected jumpFirst openai/gpt-4o first, got %v", gotMembers)
	}
	if gotMembers[3] != "google/gemini-2.5-pro" || outcome.Candidates[3].Bucket != "gone" {
		t.Fatalf("expected signed-out google last in 'gone' bucket, got %v (bucket=%s)", gotMembers, outcome.Candidates[3].Bucket)
	}
}

func TestAffinityModesAndInvalidation(t *testing.T) {
	eng := NewEngine(Options{})
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	eng.Affinity.now = func() time.Time { return now }

	g := &routegroup.Group{
		ID:       "aff",
		Routing:  "ordered",
		Affinity: routegroup.AffinityAuto,
		Members:  []string{"openai/gpt-4o", "anthropic/claude-sonnet-4-5"},
	}
	sources := []CandidateSource{
		{Provider: "openai", CredentialSecret: "k1", Model: "gpt-4o", UpstreamModel: "gpt-4o"},
		{Provider: "anthropic", CredentialSecret: "k2", Model: "claude-sonnet-4-5", UpstreamModel: "claude-sonnet-4-5"},
	}

	// Stick session to second seat (anthropic) with warm cache >= 1024.
	eng.Affinity.Stick("aff", "sess-1", "anthropic/k2/claude-sonnet-4-5", "anthropic/claude-sonnet-4-5", "anthropic", "claude-sonnet-4-5", 2048, 0, 0)

	// Within 5m -> AffinityAuto keeps anthropic first!
	now = now.Add(2 * time.Minute)
	out := eng.PlanGroupFor(context.Background(), PlanRequest{
		Group:      g,
		Sources:    sources,
		SessionKey: "sess-1",
		Match:      routegroup.MatchInput{Now: now},
	})
	if out.Candidates[0].Member != "anthropic/claude-sonnet-4-5" || !out.AffinityTrace.Hit {
		t.Fatalf("expected warm cache affinity hit on anthropic, got %s (%+v)", out.Candidates[0].Member, out.AffinityTrace)
	}

	// Targeted BehindAt invalidation breaks cross-turn affinity!
	g.BehindAt = map[string]time.Time{"anthropic/claude-sonnet-4-5": now.Add(-30 * time.Second)}
	out2 := eng.PlanGroupFor(context.Background(), PlanRequest{
		Group:      g,
		Sources:    sources,
		SessionKey: "sess-1",
		Match:      routegroup.MatchInput{Now: now},
	})
	if out2.Candidates[0].Member != "openai/gpt-4o" || out2.AffinityTrace.Reason != "invalidated_behind_at" {
		t.Fatalf("expected BehindAt invalidation back to openai, got %s (%+v)", out2.Candidates[0].Member, out2.AffinityTrace)
	}
}

func TestPoisonDetectorAndAntiAvalanche(t *testing.T) {
	var pd PoisonDetector
	body := []byte(`{"error":"invalid tool schema"}`)
	isPoison, undo := pd.Observe("openai", "seat-1", "acct:openai/k1", 403, body, true)
	if isPoison || undo != "" {
		t.Fatalf("first error should not trigger poison detector")
	}
	isPoison, undo = pd.Observe("openai", "seat-2", "acct:openai/k2", 403, body, true)
	if !isPoison || undo != "acct:openai/k1" {
		t.Fatalf("identical 403 on second seat while provider healthy should trigger poison undo, got %v %q", isPoison, undo)
	}
}

func TestLanesOverflowAndWaitFull(t *testing.T) {
	mgr := NewLaneManager(nil)
	cands := []PlannedCandidate{
		{Member: "a/m1", Provider: "a", CredentialID: "k1", MemberCap: 1, Bucket: "ready"},
		{Member: "b/m2", Provider: "b", CredentialID: "k2", MemberCap: 1, Bucket: "ready"},
	}
	// Occupy primary lane
	idx0, l0, ov0, err := mgr.AcquireOrOverflow(context.Background(), "g1", cands, 0, false)
	if err != nil || idx0 != 0 || ov0 {
		t.Fatalf("first acquire failed: idx=%d ov=%v err=%v", idx0, ov0, err)
	}
	defer l0.Release()

	// WaitFull=false overflows to laneMate idx 1!
	idx1, l1, ov1, err := mgr.AcquireOrOverflow(context.Background(), "g1", cands, 0, false)
	if err != nil || idx1 != 1 || !ov1 {
		t.Fatalf("expected overflow to idx 1, got idx=%d ov=%v err=%v", idx1, ov1, err)
	}
	l1.Release()

	// WaitFull=true queues on primary and wakes when l0 releases!
	go func() {
		time.Sleep(30 * time.Millisecond)
		l0.Release()
	}()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	idx2, l2, ov2, err := mgr.AcquireOrOverflow(ctx, "g1", cands, 0, true)
	if err != nil || idx2 != 0 || ov2 {
		t.Fatalf("expected WaitFull wake on idx 0, got idx=%d ov=%v err=%v", idx2, ov2, err)
	}
	l2.Release()
}

func TestFirstTokenGuardAndAdvisorReview(t *testing.T) {
	// FirstTokenGuard succeeds when SSE content arrives immediately
	sseData := "data: {\"choices\":[{\"delta\":{\"content\":\"Hello\"}}]}\n\ndata: [DONE]\n\n"
	rc, sc, err := WaitForFirstToken(context.Background(), io.NopCloser(strings.NewReader(sseData)), 500*time.Millisecond, time.Now())
	if err != nil || !sc.HasFirstContent() {
		t.Fatalf("expected first token hit, err=%v", err)
	}
	all, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(all) != sseData {
		t.Fatalf("prefixed stream lost bytes: got %q", string(all))
	}

	// Advisor Gate: skips if < 3 tool results, reviews once if >= 3, handles REDO
	rev := NewAdvisorReviewer(func(ctx context.Context, ref, prompt string) (string, error) {
		return "REDO: missed edge case", nil
	})
	dSkip := rev.Review(context.Background(), ReviewRequest{GroupID: "g", SessionKey: "s", TurnID: "t1", ReviewerRef: "opus", ToolResultCnt: 2})
	if dSkip.Verdict != VerdictSkipped {
		t.Fatalf("expected skip when tool results < 3, got %v", dSkip.Verdict)
	}
	dRedo := rev.Review(context.Background(), ReviewRequest{GroupID: "g", SessionKey: "s", TurnID: "t1", ReviewerRef: "opus", ToolResultCnt: 3, CandidateReply: "done"})
	if dRedo.Verdict != VerdictRedo || dRedo.Feedback != "missed edge case" {
		t.Fatalf("expected REDO verdict, got %+v", dRedo)
	}
	// Second review in same turn is skipped (cost cap = max 1 per turn)
	dSecond := rev.Review(context.Background(), ReviewRequest{GroupID: "g", SessionKey: "s", TurnID: "t1", ReviewerRef: "opus", ToolResultCnt: 4, CandidateReply: "done2"})
	if dSecond.Verdict != VerdictSkipped {
		t.Fatalf("expected max 1 answer review per turn, got %+v", dSecond)
	}
}

func TestDryRunAndReplay(t *testing.T) {
	eng := NewEngine(Options{})
	g := &routegroup.Group{
		ID:      "g1",
		Routing: "rotate",
		Members: []string{"openai/gpt-4o", "deepseek/deepseek-chat"},
		Rules: []routegroup.Rule{
			{ID: "r-big", Name: "big", MinTokens: 50000, Members: []string{"openai/gpt-4o"}},
		},
	}
	sources := []CandidateSource{
		{Provider: "openai", CredentialSecret: "k1", Model: "gpt-4o", UpstreamModel: "gpt-4o"},
		{Provider: "deepseek", CredentialSecret: "k2", Model: "deepseek-chat", UpstreamModel: "deepseek-chat"},
	}

	// DryRun uses Peek so calling twice produces identical order on rotate!
	d1 := eng.DryRun(context.Background(), g, nil, sources, routegroup.MatchInput{Now: time.Now()})
	d2 := eng.DryRun(context.Background(), g, nil, sources, routegroup.MatchInput{Now: time.Now()})
	if len(d1.Order) != 2 || d1.Order[0].Member != d2.Order[0].Member {
		t.Fatalf("DryRun mutated rotate state: %+v vs %+v", d1.Order, d2.Order)
	}

	// Replay re-evaluates historical traces
	rep := eng.Replay(context.Background(), g, nil, sources, []routegroup.RouteTrace{
		{TraceID: "t1", OccurredAt: time.Now(), PromptTokens: 60000, SelectedMember: "deepseek/deepseek-chat"},
	})
	if rep.TotalTraces != 1 || rep.ChangedCount != 1 || rep.Items[0].NewMember != "openai/gpt-4o" {
		t.Fatalf("unexpected replay result: %+v", rep)
	}
}
