package runtime

import (
	"context"
	"time"
)

const (
	// MaxPatienceRounds caps full-candidate replan retries.
	MaxPatienceRounds = 12
	// HeartbeatInterval emits SSE comment heartbeats during Patience waits so agents stay connected.
	HeartbeatInterval = 5 * time.Second
)

var patienceSchedule = []time.Duration{
	2 * time.Second,
	4 * time.Second,
	8 * time.Second,
	16 * time.Second,
	30 * time.Second,
}

// IsBusyFailure reports whether a failure is transient/self-healing and eligible
// for Patience full-pool replanning (408/500/502/503/504/529/520-524, non-credit 429, overloaded).
func IsBusyFailure(statusCode int, kind FailureKind) bool {
	if kind == FailCredit || kind == FailAuth || kind == FailRestricted || kind == FailSuspended || kind == FailSafety || kind == FailModelLack {
		return false
	}
	if kind == FailRate || kind == FailOverloaded || kind == FailUnreached {
		return true
	}
	switch statusCode {
	case 408, 429, 500, 502, 503, 504, 520, 521, 522, 523, 524, 529:
		return true
	default:
		return false
	}
}

// PatienceWaitDelay calculates the wait duration for round (1-based), respecting
// both the exponential schedule (2s, 4s, 8s, 16s, 30s...) and the earliest Retry-After,
// clamped to the remaining budget. Returns (delay, canWait).
func PatienceWaitDelay(round int, earliestRetryAfter, remainingBudget time.Duration) (time.Duration, bool) {
	if round <= 0 || round > MaxPatienceRounds || remainingBudget <= 0 {
		return 0, false
	}
	idx := round - 1
	if idx >= len(patienceSchedule) {
		idx = len(patienceSchedule) - 1
	}
	delay := patienceSchedule[idx]
	if earliestRetryAfter > delay {
		delay = earliestRetryAfter
	}
	if delay > remainingBudget {
		// If even the minimum wait exceeds budget, stop waiting unless remainingBudget >= 1s and no stricter Retry-After.
		if earliestRetryAfter > remainingBudget || remainingBudget < time.Second {
			return 0, false
		}
		delay = remainingBudget
	}
	return delay, true
}

// SleepWithHeartbeat waits for delay while periodically invoking onHeartbeat
// (used to send ": keep-alive\n\n" SSE comments on streaming requests).
func SleepWithHeartbeat(ctx context.Context, delay time.Duration, onHeartbeat func()) error {
	if delay <= 0 {
		return nil
	}
	deadline := time.NewTimer(delay)
	defer deadline.Stop()

	var ticker *time.Ticker
	var tickCh <-chan time.Time
	if onHeartbeat != nil && delay > HeartbeatInterval {
		ticker = time.NewTicker(HeartbeatInterval)
		defer ticker.Stop()
		tickCh = ticker.C
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			return nil
		case <-tickCh:
			onHeartbeat()
		}
	}
}
