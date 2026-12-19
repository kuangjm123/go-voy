package ledger

import aigwv1 "go-voy/api/aigw/v1"

// ComputeMicros calculates cost in 1e-6 currency units using pure int64
// arithmetic with round-half-up to the nearest micro. Zero float64 is used.
func ComputeMicros(rule PricingRule, promptTokens, completionTokens uint64) int64 {
	inCost := (int64(promptTokens)*rule.InputMicrosPer1K + 500) / 1000
	outCost := (int64(completionTokens)*rule.OutputMicrosPer1K + 500) / 1000
	return inCost + outCost
}

// ComputeMicrosDetailed calculates cost in 1e-6 currency units taking Prompt Cache
// read/creation and Reasoning token rates into account when configured on rule.
func ComputeMicrosDetailed(rule PricingRule, promptTokens, completionTokens, cachedInputTokens, cacheCreationTokens, reasoningTokens uint64) int64 {
	var inCost int64
	if rule.CachedInputMicrosPer1K > 0 || rule.CacheCreationMicrosPer1K > 0 {
		cached := cachedInputTokens
		created := cacheCreationTokens
		regularIn := uint64(0)
		if promptTokens > cached+created {
			regularIn = promptTokens - cached - created
		}
		cachedRate := rule.CachedInputMicrosPer1K
		if cachedRate == 0 {
			cachedRate = rule.InputMicrosPer1K
		}
		createRate := rule.CacheCreationMicrosPer1K
		if createRate == 0 {
			createRate = rule.InputMicrosPer1K
		}
		inCost = (int64(regularIn)*rule.InputMicrosPer1K + 500) / 1000
		inCost += (int64(cached)*cachedRate + 500) / 1000
		inCost += (int64(created)*createRate + 500) / 1000
	} else {
		inCost = (int64(promptTokens)*rule.InputMicrosPer1K + 500) / 1000
	}

	var outCost int64
	if rule.ReasoningMicrosPer1K > 0 && reasoningTokens > 0 {
		regularOut := uint64(0)
		if completionTokens > reasoningTokens {
			regularOut = completionTokens - reasoningTokens
		}
		outCost = (int64(regularOut)*rule.OutputMicrosPer1K + 500) / 1000
		outCost += (int64(reasoningTokens)*rule.ReasoningMicrosPer1K + 500) / 1000
	} else {
		outCost = (int64(completionTokens)*rule.OutputMicrosPer1K + 500) / 1000
	}
	return inCost + outCost
}

// ComputeEventActualMicros resolves the authoritative actual amount for a
// SETTLE event from the pricing table matching (pricing_version, provider, upstream_model)
// with wildcard "*" fallback (falling back to the event's reported actual_amount_micros
// if no rule matches).
func ComputeEventActualMicros(rules map[pricingKey]PricingRule, ev *aigwv1.BillingEvent) int64 {
	if ev == nil {
		return 0
	}
	if len(ev.GetAttempts()) > 0 {
		last := ev.GetAttempts()[len(ev.GetAttempts())-1]
		ver := ev.GetPricingVersion()
		prov := last.GetProvider()
		model := ev.GetUpstreamModel()
		if model != "" {
			if rule, ok := rules[pricingKey{version: ver, provider: prov, model: model}]; ok {
				return ComputeMicrosDetailed(rule, ev.GetPromptTokens(), ev.GetCompletionTokens(), ev.GetCachedInputTokens(), ev.GetCacheCreationTokens(), ev.GetReasoningTokens())
			}
			if rule, ok := rules[pricingKey{version: ver, provider: prov, model: "*"}]; ok {
				return ComputeMicrosDetailed(rule, ev.GetPromptTokens(), ev.GetCompletionTokens(), ev.GetCachedInputTokens(), ev.GetCacheCreationTokens(), ev.GetReasoningTokens())
			}
		} else {
			if rule, ok := rules[pricingKey{version: ver, provider: prov, model: "*"}]; ok {
				return ComputeMicrosDetailed(rule, ev.GetPromptTokens(), ev.GetCompletionTokens(), ev.GetCachedInputTokens(), ev.GetCacheCreationTokens(), ev.GetReasoningTokens())
			}
			// Legacy compatibility when callers omit upstream_model and only one rule exists for (version, provider).
			var matched PricingRule
			matches := 0
			for k, rule := range rules {
				if k.version == ver && k.provider == prov {
					matched = rule
					matches++
				}
			}
			if matches == 1 {
				return ComputeMicrosDetailed(matched, ev.GetPromptTokens(), ev.GetCompletionTokens(), ev.GetCachedInputTokens(), ev.GetCacheCreationTokens(), ev.GetReasoningTokens())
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
