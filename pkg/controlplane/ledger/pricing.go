package ledger

import aigwv1 "go-voy/api/aigw/v1"

// ComputeMicros calculates cost in 1e-6 currency units using pure int64
// arithmetic with round-half-up to the nearest micro. Zero float64 is used.
func ComputeMicros(rule PricingRule, promptTokens, completionTokens uint64) int64 {
	inCost := (int64(promptTokens)*rule.InputMicrosPer1K + 500) / 1000
	outCost := (int64(completionTokens)*rule.OutputMicrosPer1K + 500) / 1000
	return inCost + outCost
}

// ComputeEventActualMicros resolves the authoritative actual amount for a
// SETTLE event from the pricing table (falling back to the event's reported
// actual_amount_micros if no rule matches).
func ComputeEventActualMicros(rules map[pricingKey]PricingRule, ev *aigwv1.BillingEvent) int64 {
	if ev == nil {
		return 0
	}
	if len(ev.GetAttempts()) > 0 {
		last := ev.GetAttempts()[len(ev.GetAttempts())-1]
		// Match pricing rule if present.
		for k, rule := range rules {
			if k.version == ev.GetPricingVersion() && k.provider == last.GetProvider() {
				return ComputeMicros(rule, ev.GetPromptTokens(), ev.GetCompletionTokens())
			}
		}
	}
	if ev.ActualAmountMicros != nil {
		return *ev.ActualAmountMicros
	}
	return 0
}

type pricingKey struct {
	version  string
	provider string
	model    string
}
