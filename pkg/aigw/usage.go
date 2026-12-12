package aigw

import (
	"encoding/json"

	"go-voy/pkg/aigw/codec"
)

const (
	// DefaultMaxCompletionTokens is used when a request omits max_tokens and
	// max_completion_tokens so TPM/quota reservation remains bounded.
	DefaultMaxCompletionTokens int64 = 1024

	// DefaultMicrosPerToken is the deterministic M3 integer rate used when a
	// QuotaPolicy uses UNIT_MICROS before M4 control-plane pricing arrives.
	DefaultMicrosPerToken int64 = 10
)

// TokenUsageSource describes how usage token counts were obtained.
type TokenUsageSource string

const (
	TokenUsageUpstream  TokenUsageSource = "UPSTREAM"
	TokenUsageEstimated TokenUsageSource = "ESTIMATED"
	TokenUsageUnknown   TokenUsageSource = "UNKNOWN"
)

// Usage holds integer token counts for one downstream request.
type Usage struct {
	PromptTokens     int64
	CompletionTokens int64
	TotalTokens      int64
	Source           TokenUsageSource
	PricingVersion   string
}

// EstimateRequestTokens estimates pre-request total tokens (prompt + completion
// upper bound) using integer arithmetic without retaining prompt text.
func EstimateRequestTokens(body []byte, strategy TokenEstimationStrategy, defaultMaxTokens int64) int64 {
	if defaultMaxTokens <= 0 {
		defaultMaxTokens = DefaultMaxCompletionTokens
	}
	var parsed struct {
		Messages            json.RawMessage `json:"messages"`
		MaxTokens           *int64          `json:"max_tokens"`
		MaxCompletionTokens *int64          `json:"max_completion_tokens"`
	}
	_ = json.Unmarshal(body, &parsed)

	maxComp := defaultMaxTokens
	if parsed.MaxCompletionTokens != nil && *parsed.MaxCompletionTokens > 0 {
		maxComp = *parsed.MaxCompletionTokens
	} else if parsed.MaxTokens != nil && *parsed.MaxTokens > 0 {
		maxComp = *parsed.MaxTokens
	}

	if strategy == EstimationMaxTokensOnly {
		return maxComp
	}
	promptEst := (int64(len(parsed.Messages)) + 3) / 4
	if promptEst <= 0 {
		promptEst = (int64(len(body)) + 3) / 4
	}
	return promptEst + maxComp
}

// EstimateQuotaAmount converts token count to the QuotaPolicy's unit using
// int64 arithmetic (never float64).
func EstimateQuotaAmount(unit QuotaUnit, tokens int64) int64 {
	if tokens <= 0 {
		return 0
	}
	if unit == UnitMicros {
		return tokens * DefaultMicrosPerToken
	}
	return tokens
}

// ExtractOpenAIUsage parses OpenAI-compatible response usage, falling back to
// byte-length estimation on 2xx responses without a usage block, or UNKNOWN when
// an attempt was billable but no valid response was received.
func ExtractOpenAIUsage(statusCode int, respBody []byte, hasBillableAttempt bool) Usage {
	return ExtractUsageForProtocol(codec.ProtocolOpenAIChat, statusCode, respBody, hasBillableAttempt)
}

// ExtractUsageForProtocol parses canonical response usage across Chat
// Completions, Responses API, and Anthropic Messages, falling back to
// byte-length estimation on 2xx responses without usage or UNKNOWN otherwise.
func ExtractUsageForProtocol(protocol codec.Protocol, statusCode int, respBody []byte, hasBillableAttempt bool) Usage {
	if statusCode >= 200 && statusCode < 300 {
		if tc := codec.ExtractReplyUsage(protocol, statusCode, respBody); tc.Found {
			return Usage{
				PromptTokens:     tc.PromptTokens,
				CompletionTokens: tc.CompletionTokens,
				TotalTokens:      tc.TotalTokens,
				Source:           TokenUsageUpstream,
				PricingVersion:   "m3-local-estimate",
			}
		}
		var envelope struct {
			Usage *struct {
				PromptTokens     int64 `json:"prompt_tokens"`
				CompletionTokens int64 `json:"completion_tokens"`
				TotalTokens      int64 `json:"total_tokens"`
			} `json:"usage"`
		}
		if err := json.Unmarshal(respBody, &envelope); err == nil && envelope.Usage != nil {
			u := envelope.Usage
			total := u.TotalTokens
			if total == 0 {
				total = u.PromptTokens + u.CompletionTokens
			}
			if total > 0 || u.PromptTokens > 0 || u.CompletionTokens > 0 {
				return Usage{
					PromptTokens:     u.PromptTokens,
					CompletionTokens: u.CompletionTokens,
					TotalTokens:      total,
					Source:           TokenUsageUpstream,
					PricingVersion:   "m3-local-estimate",
				}
			}
		}
		estComp := (int64(len(respBody)) + 3) / 4
		if estComp < 1 {
			estComp = 1
		}
		return Usage{
			CompletionTokens: estComp,
			TotalTokens:      estComp,
			Source:           TokenUsageEstimated,
			PricingVersion:   "m3-local-estimate",
		}
	}
	if hasBillableAttempt {
		return Usage{
			Source:         TokenUsageUnknown,
			PricingVersion: "m3-local-estimate",
		}
	}
	return Usage{
		PricingVersion: "m3-local-estimate",
	}
}
