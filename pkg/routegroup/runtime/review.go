package runtime

import (
	"context"
	"strings"
	"sync"
	"time"
)

const (
	// ReviewLeast requires at least 3 tool results in a working turn before invoking Advisor Gate.
	ReviewLeast = 3
	// ReviewStall triggers at most 1 mid-turn stall check at 30 steps.
	ReviewStall = 30
	// ReviewMost caps context sent to the reviewer via middle truncation (~100k tokens ≈ 400k chars).
	ReviewMostTokens = 100_000
	ReviewMostChars  = ReviewMostTokens * 4
	// ReviewTimeout caps Advisor Gate latency before Fail-Open approval.
	ReviewTimeout = 2 * time.Minute
)

// ReviewVerdict is the outcome of an Advisor Gate check.
type ReviewVerdict string

const (
	VerdictApprove  ReviewVerdict = "APPROVE"
	VerdictRedo     ReviewVerdict = "REDO"
	VerdictFailOpen ReviewVerdict = "FAIL_OPEN"
	VerdictSkipped  ReviewVerdict = "SKIPPED"
)

// ReviewRequest carries the candidate final answer and turn metadata for Advisor Gate.
type ReviewRequest struct {
	GroupID        string
	SessionKey     string
	TurnID         string
	ReviewerRef    string
	ToolResultCnt  int
	StepCount      int
	HasToolCalls   bool
	TranscriptText string
	CandidateReply string
}

// ReviewDecision is returned by AdvisorReviewer.Review.
type ReviewDecision struct {
	Verdict  ReviewVerdict
	Feedback string
}

// ReviewCaller invokes the configured strong reviewer member and returns its raw text verdict.
type ReviewCaller func(ctx context.Context, reviewerRef, prompt string) (string, error)

type reviewedTurnState struct {
	answerReviewed bool
	stallChecked   bool
	updatedAt      time.Time
}

// AdvisorReviewer enforces Magpie's Advisor Gate cost boundaries and Fail-Open safety:
//   - Only reviews final non-tool-call answers after >= 3 tool results
//   - At most 1 answer review and 1 stall check (step >= 30) per turn
//   - Middle-truncates transcript to 100k tokens
//   - 2-minute timeout or any reviewer error Fails-Open (approves original reply)
type AdvisorReviewer struct {
	mu     sync.Mutex
	turns  map[string]*reviewedTurnState
	caller ReviewCaller
}

// NewAdvisorReviewer constructs an AdvisorReviewer.
func NewAdvisorReviewer(caller ReviewCaller) *AdvisorReviewer {
	return &AdvisorReviewer{
		turns:  make(map[string]*reviewedTurnState, 128),
		caller: caller,
	}
}

// SetCaller installs or updates the reviewer invocation function.
func (r *AdvisorReviewer) SetCaller(fn ReviewCaller) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.caller = fn
	r.mu.Unlock()
}

// Review evaluates whether the candidate reply should be approved or redone by ReviewerRef.
func (r *AdvisorReviewer) Review(ctx context.Context, req ReviewRequest) ReviewDecision {
	if r == nil || strings.TrimSpace(req.ReviewerRef) == "" {
		return ReviewDecision{Verdict: VerdictSkipped}
	}
	// Only review final answers without pending tool calls (unless stall check triggers).
	isStallCheck := req.StepCount >= ReviewStall
	if req.HasToolCalls && !isStallCheck {
		return ReviewDecision{Verdict: VerdictSkipped}
	}
	if !isStallCheck && req.ToolResultCnt < ReviewLeast {
		return ReviewDecision{Verdict: VerdictSkipped}
	}

	turnKey := req.GroupID + "|" + req.SessionKey + "|" + req.TurnID
	r.mu.Lock()
	caller := r.caller
	st, ok := r.turns[turnKey]
	if !ok {
		if len(r.turns) > 2048 {
			r.evictOldestLocked()
		}
		st = &reviewedTurnState{updatedAt: time.Now()}
		r.turns[turnKey] = st
	}
	if isStallCheck {
		if st.stallChecked {
			r.mu.Unlock()
			return ReviewDecision{Verdict: VerdictSkipped}
		}
		st.stallChecked = true
	} else {
		if st.answerReviewed {
			r.mu.Unlock()
			return ReviewDecision{Verdict: VerdictSkipped}
		}
		st.answerReviewed = true
	}
	st.updatedAt = time.Now()
	r.mu.Unlock()

	if caller == nil {
		return ReviewDecision{Verdict: VerdictFailOpen}
	}

	truncated := middleTruncate(req.TranscriptText+"\n\n--- CANDIDATE FINAL ANSWER ---\n"+req.CandidateReply, ReviewMostChars)
	rCtx, cancel := context.WithTimeout(ctx, ReviewTimeout)
	defer cancel()

	raw, err := caller(rCtx, req.ReviewerRef, truncated)
	if err != nil {
		return ReviewDecision{Verdict: VerdictFailOpen, Feedback: err.Error()}
	}
	trimmed := strings.TrimSpace(raw)
	if strings.HasPrefix(strings.ToUpper(trimmed), "REDO:") {
		return ReviewDecision{
			Verdict:  VerdictRedo,
			Feedback: strings.TrimSpace(trimmed[5:]),
		}
	}
	return ReviewDecision{Verdict: VerdictApprove, Feedback: trimmed}
}

func middleTruncate(s string, maxChars int) string {
	if maxChars <= 0 || len(s) <= maxChars {
		return s
	}
	half := maxChars / 2
	return s[:half] + "\n...[middle truncated for advisor review]...\n" + s[len(s)-half:]
}

func (r *AdvisorReviewer) evictOldestLocked() {
	var oldestKey string
	var oldestTime time.Time
	for k, v := range r.turns {
		if oldestKey == "" || v.updatedAt.Before(oldestTime) {
			oldestKey = k
			oldestTime = v.updatedAt
		}
	}
	if oldestKey != "" {
		delete(r.turns, oldestKey)
	}
}
