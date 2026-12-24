package aigw

import (
	"encoding/json"
	"math"

	"go-voy/pkg/aigw/codec"
	"go-voy/pkg/controlplane/pricing"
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
	PromptTokens        int64
	CompletionTokens    int64
	TotalTokens         int64
	CachedInputTokens   int64
	CacheCreationTokens int64
	CacheWrite1hTokens  int64
	ReasoningTokens     int64
	ServedModel         string
	Source              TokenUsageSource
	PricingVersion      string
}

// EstimateRequestTokens estimates pre-request total tokens (prompt + completion
// upper bound) using integer arithmetic without retaining prompt text.
// Supports OpenAI Chat (messages/max_tokens/max_completion_tokens),
// Anthropic Messages, and OpenAI Responses (input/max_output_tokens),
// while stripping base64 media blobs so multimodal requests are not over-counted.
func EstimateRequestTokens(body []byte, strategy TokenEstimationStrategy, defaultMaxTokens int64) int64 {
	if defaultMaxTokens <= 0 {
		defaultMaxTokens = DefaultMaxCompletionTokens
	}
	var parsed struct {
		Messages            json.RawMessage `json:"messages"`
		Input               json.RawMessage `json:"input"`
		System              json.RawMessage `json:"system"`
		Instructions        json.RawMessage `json:"instructions"`
		MaxTokens           *int64          `json:"max_tokens"`
		MaxCompletionTokens *int64          `json:"max_completion_tokens"`
		MaxOutputTokens     *int64          `json:"max_output_tokens"`
	}
	_ = json.Unmarshal(body, &parsed)

	maxComp := defaultMaxTokens
	if parsed.MaxCompletionTokens != nil && *parsed.MaxCompletionTokens > 0 {
		maxComp = *parsed.MaxCompletionTokens
	} else if parsed.MaxOutputTokens != nil && *parsed.MaxOutputTokens > 0 {
		maxComp = *parsed.MaxOutputTokens
	} else if parsed.MaxTokens != nil && *parsed.MaxTokens > 0 {
		maxComp = *parsed.MaxTokens
	}
	const maxEstimatedCompletionTokens int64 = 10_000_000
	if maxComp > maxEstimatedCompletionTokens {
		maxComp = maxEstimatedCompletionTokens
	}

	if strategy == EstimationMaxTokensOnly {
		return maxComp
	}
	promptBytes := estimatedPromptTextBytes(parsed.Messages) +
		estimatedPromptTextBytes(parsed.Input) +
		estimatedPromptTextBytes(parsed.System) +
		estimatedPromptTextBytes(parsed.Instructions)
	if promptBytes <= 0 {
		promptBytes = estimatedPromptTextBytes(body)
	}
	promptEst := (promptBytes + 3) / 4
	if promptEst > math.MaxInt64-maxComp {
		return math.MaxInt64
	}
	return promptEst + maxComp
}

// estimatedPromptTextBytes returns approximate text byte length while capping
// embedded base64 data URIs / image payloads to a bounded tile-equivalent cost
// (~1024 bytes => ~256 tokens per image) so multimodal requests do not explode
// into hundreds of thousands of false tokens.
func estimatedPromptTextBytes(raw []byte) int64 {
	if len(raw) == 0 {
		return 0
	}
	// Fast path when no base64 media payload is present.
	if !bytesContainsBase64Media(raw) {
		return int64(len(raw))
	}
	const mediaEquivalentBytes int64 = 1024
	var total int64
	var walk func(v any)
	walk = func(v any) {
		switch x := v.(type) {
		case string:
			if len(x) > 512 && (isBase64DataURI(x) || looksLikeBase64Blob(x)) {
				total += mediaEquivalentBytes
			} else {
				total += int64(len(x))
			}
		case []any:
			for _, elem := range x {
				walk(elem)
			}
		case map[string]any:
			for k, val := range x {
				if k == "data" {
					if s, ok := val.(string); ok && len(s) > 512 {
						total += mediaEquivalentBytes
						continue
					}
				}
				walk(val)
			}
		}
	}
	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return int64(len(raw))
	}
	walk(decoded)
	return total
}

func bytesContainsBase64Media(b []byte) bool {
	if len(b) < 512 {
		return false
	}
	for i := 0; i+7 < len(b); i++ {
		if b[i] == ';' && b[i+1] == 'b' && b[i+2] == 'a' && b[i+3] == 's' && b[i+4] == 'e' && b[i+5] == '6' && b[i+6] == '4' {
			return true
		}
		if b[i] == '"' && b[i+1] == 'd' && b[i+2] == 'a' && b[i+3] == 't' && b[i+4] == 'a' && b[i+5] == '"' && b[i+6] == ':' {
			return true
		}
	}
	return false
}

func isBase64DataURI(s string) bool {
	return len(s) > 20 && s[0] == 'd' && s[1] == 'a' && s[2] == 't' && s[3] == 'a' && s[4] == ':'
}

func looksLikeBase64Blob(s string) bool {
	if len(s) < 1024 {
		return false
	}
	sample := s[:256]
	for i := 0; i < len(sample); i++ {
		c := sample[i]
		if !((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '+' || c == '/' || c == '=' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

// EstimateQuotaAmount converts token count to the QuotaPolicy's unit using
// int64 arithmetic (never float64).
func EstimateQuotaAmount(unit QuotaUnit, tokens int64) int64 {
	if tokens <= 0 {
		return 0
	}
	if unit == UnitMicros {
		if tokens > math.MaxInt64/DefaultMicrosPerToken {
			return math.MaxInt64
		}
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
		// 1. Canonical 4-protocol usage normalization (OpenAI Chat/Responses, Anthropic 5m/1h, Gemini thoughts+cache).
		norm, served, normOK := pricing.NormalizeUsageJSON(string(protocol), respBody)
		tc := codec.ExtractReplyUsage(protocol, statusCode, respBody)
		if normOK {
			prompt := norm.Input + norm.CacheRead + norm.CacheWrite
			comp := norm.Output
			reasoning := tc.ReasoningTokens
			return Usage{
				PromptTokens:        prompt,
				CompletionTokens:    comp,
				TotalTokens:         prompt + comp,
				CachedInputTokens:   norm.CacheRead,
				CacheCreationTokens: norm.CacheWrite,
				CacheWrite1hTokens:  norm.CacheWrite1h,
				ReasoningTokens:     reasoning,
				ServedModel:         served,
				Source:              TokenUsageUpstream,
				PricingVersion:      "m3-local-estimate",
			}
		}
		if tc.Found {
			return Usage{
				PromptTokens:        tc.PromptTokens,
				CompletionTokens:    tc.CompletionTokens,
				TotalTokens:         tc.TotalTokens,
				CachedInputTokens:   tc.CachedInputTokens,
				CacheCreationTokens: tc.CacheCreationTokens,
				ReasoningTokens:     tc.ReasoningTokens,
				ServedModel:         served,
				Source:              TokenUsageUpstream,
				PricingVersion:      "m3-local-estimate",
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
