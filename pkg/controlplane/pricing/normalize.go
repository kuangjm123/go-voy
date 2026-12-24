package pricing

import (
	"encoding/json"
	"strings"
)

// NormalizeOpenAIChatUsage normalizes OpenAI Chat Completions usage payloads
// (including DeepSeek, Moonshot, Mistral, and Anthropic-relay field variants).
//
// Pitfall guard: OpenAI prompt_tokens includes cached_tokens, EXCEPT when a relay
// passes through Anthropic's cache_read_input_tokens / cache_creation_input_tokens
// without adding them to prompt_tokens (detected when prompt_tokens < cacheRead+cacheWrite).
func NormalizeOpenAIChatUsage(raw []byte) (usage NormalizedUsage, servedModel string, found bool) {
	var env struct {
		Model string `json:"model"`
		Usage *struct {
			PromptTokens             int64 `json:"prompt_tokens"`
			CompletionTokens         int64 `json:"completion_tokens"`
			PromptCacheHitTokens     int64 `json:"prompt_cache_hit_tokens"`     // DeepSeek
			CachedTokens             int64 `json:"cached_tokens"`               // Moonshot
			NumCachedTokens          int64 `json:"num_cached_tokens"`           // Mistral
			CacheReadInputTokens     int64 `json:"cache_read_input_tokens"`     // Anthropic relay
			CacheCreationInputTokens int64 `json:"cache_creation_input_tokens"` // Anthropic relay
			PromptTokensDetails      *struct {
				CachedTokens     int64 `json:"cached_tokens"`
				CacheWriteTokens int64 `json:"cache_write_tokens"`
			} `json:"prompt_tokens_details"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return NormalizedUsage{}, "", false
	}
	servedModel = strings.TrimSpace(env.Model)
	if env.Usage == nil {
		return NormalizedUsage{}, servedModel, false
	}
	u := env.Usage

	var cacheRead int64
	fromAnthropicField := false
	switch {
	case u.PromptTokensDetails != nil && u.PromptTokensDetails.CachedTokens > 0:
		cacheRead = u.PromptTokensDetails.CachedTokens
	case u.PromptCacheHitTokens > 0:
		cacheRead = u.PromptCacheHitTokens
	case u.CachedTokens > 0:
		cacheRead = u.CachedTokens
	case u.NumCachedTokens > 0:
		cacheRead = u.NumCachedTokens
	case u.CacheReadInputTokens > 0:
		cacheRead = u.CacheReadInputTokens
		fromAnthropicField = true
	}

	var cacheWrite int64
	switch {
	case u.PromptTokensDetails != nil && u.PromptTokensDetails.CacheWriteTokens > 0:
		cacheWrite = u.PromptTokensDetails.CacheWriteTokens
	case u.CacheCreationInputTokens > 0:
		cacheWrite = u.CacheCreationInputTokens
		fromAnthropicField = true
	}

	var input int64
	if fromAnthropicField && u.PromptTokens < cacheRead+cacheWrite {
		input = maxInt64(u.PromptTokens, 0)
	} else {
		input = maxInt64(u.PromptTokens-cacheRead-cacheWrite, 0)
	}
	output := maxInt64(u.CompletionTokens, 0)

	if input == 0 && output == 0 && cacheRead == 0 && cacheWrite == 0 {
		return NormalizedUsage{}, servedModel, false
	}
	return NormalizedUsage{
		Input:      input,
		Output:     output,
		CacheRead:  maxInt64(cacheRead, 0),
		CacheWrite: maxInt64(cacheWrite, 0),
	}, servedModel, true
}

// NormalizeOpenAIResponsesUsage normalizes OpenAI Responses API usage payloads.
// input_tokens includes cached_tokens and cache_write_tokens; output_tokens includes reasoning_tokens.
func NormalizeOpenAIResponsesUsage(raw []byte) (usage NormalizedUsage, servedModel string, found bool) {
	type usageObj struct {
		InputTokens        int64 `json:"input_tokens"`
		OutputTokens       int64 `json:"output_tokens"`
		InputTokensDetails *struct {
			CachedTokens     int64 `json:"cached_tokens"`
			CacheWriteTokens int64 `json:"cache_write_tokens"`
		} `json:"input_tokens_details"`
	}
	var env struct {
		Model    string    `json:"model"`
		Usage    *usageObj `json:"usage"`
		Response *struct {
			Model string    `json:"model"`
			Usage *usageObj `json:"usage"`
		} `json:"response"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return NormalizedUsage{}, "", false
	}
	servedModel = strings.TrimSpace(env.Model)
	u := env.Usage
	if env.Response != nil {
		if servedModel == "" {
			servedModel = strings.TrimSpace(env.Response.Model)
		}
		if u == nil {
			u = env.Response.Usage
		}
	}
	if u == nil {
		return NormalizedUsage{}, servedModel, false
	}
	var cacheRead, cacheWrite int64
	if u.InputTokensDetails != nil {
		cacheRead = maxInt64(u.InputTokensDetails.CachedTokens, 0)
		cacheWrite = maxInt64(u.InputTokensDetails.CacheWriteTokens, 0)
	}
	input := maxInt64(u.InputTokens-cacheRead-cacheWrite, 0)
	output := maxInt64(u.OutputTokens, 0)
	if input == 0 && output == 0 && cacheRead == 0 && cacheWrite == 0 {
		return NormalizedUsage{}, servedModel, false
	}
	return NormalizedUsage{
		Input:      input,
		Output:     output,
		CacheRead:  cacheRead,
		CacheWrite: cacheWrite,
	}, servedModel, true
}

// NormalizeAnthropicUsage normalizes Anthropic Messages API usage payloads.
// input_tokens already excludes cache_read and cache_creation tokens;
// output_tokens already includes thinking tokens;
// cache_creation separates ephemeral_5m_input_tokens and ephemeral_1h_input_tokens.
func NormalizeAnthropicUsage(raw []byte) (usage NormalizedUsage, servedModel string, found bool) {
	type usageObj struct {
		InputTokens              int64 `json:"input_tokens"`
		OutputTokens             int64 `json:"output_tokens"`
		CacheReadInputTokens     int64 `json:"cache_read_input_tokens"`
		CacheCreationInputTokens int64 `json:"cache_creation_input_tokens"`
		CacheCreation            *struct {
			Ephemeral5mInputTokens int64 `json:"ephemeral_5m_input_tokens"`
			Ephemeral1hInputTokens int64 `json:"ephemeral_1h_input_tokens"`
		} `json:"cache_creation"`
	}
	var env struct {
		Model   string    `json:"model"`
		Usage   *usageObj `json:"usage"`
		Message *struct {
			Model string    `json:"model"`
			Usage *usageObj `json:"usage"`
		} `json:"message"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return NormalizedUsage{}, "", false
	}
	servedModel = strings.TrimSpace(env.Model)
	u := env.Usage
	if env.Message != nil {
		if servedModel == "" {
			servedModel = strings.TrimSpace(env.Message.Model)
		}
		if u == nil {
			u = env.Message.Usage
		}
	}
	if u == nil {
		return NormalizedUsage{}, servedModel, false
	}
	var cw5m, cw1h int64
	if u.CacheCreation != nil {
		cw5m = maxInt64(u.CacheCreation.Ephemeral5mInputTokens, 0)
		cw1h = maxInt64(u.CacheCreation.Ephemeral1hInputTokens, 0)
	}
	cacheWrite := maxInt64(u.CacheCreationInputTokens, cw5m+cw1h)
	input := maxInt64(u.InputTokens, 0)
	output := maxInt64(u.OutputTokens, 0)
	cacheRead := maxInt64(u.CacheReadInputTokens, 0)
	if input == 0 && output == 0 && cacheRead == 0 && cacheWrite == 0 {
		return NormalizedUsage{}, servedModel, false
	}
	return NormalizedUsage{
		Input:        input,
		Output:       output,
		CacheRead:    cacheRead,
		CacheWrite:   cacheWrite,
		CacheWrite1h: minInt64(cw1h, cacheWrite),
	}, servedModel, true
}

// NormalizeGeminiUsage normalizes Google Gemini generateContent usageMetadata.
// promptTokenCount includes cachedContentTokenCount;
// candidatesTokenCount EXCLUDES thoughtsTokenCount, so Output = candidates + thoughts.
func NormalizeGeminiUsage(raw []byte) (usage NormalizedUsage, servedModel string, found bool) {
	var env struct {
		ModelVersion  string `json:"modelVersion"`
		UsageMetadata *struct {
			PromptTokenCount        int64 `json:"promptTokenCount"`
			CachedContentTokenCount int64 `json:"cachedContentTokenCount"`
			CandidatesTokenCount    int64 `json:"candidatesTokenCount"`
			ThoughtsTokenCount      int64 `json:"thoughtsTokenCount"`
		} `json:"usageMetadata"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return NormalizedUsage{}, "", false
	}
	servedModel = strings.TrimSpace(env.ModelVersion)
	if env.UsageMetadata == nil {
		return NormalizedUsage{}, servedModel, false
	}
	u := env.UsageMetadata
	cacheRead := maxInt64(u.CachedContentTokenCount, 0)
	input := maxInt64(u.PromptTokenCount-cacheRead, 0)
	output := maxInt64(u.CandidatesTokenCount, 0) + maxInt64(u.ThoughtsTokenCount, 0)
	if input == 0 && output == 0 && cacheRead == 0 {
		return NormalizedUsage{}, servedModel, false
	}
	return NormalizedUsage{
		Input:     input,
		Output:    output,
		CacheRead: cacheRead,
	}, servedModel, true
}

// NormalizeUsageJSON dispatches to the protocol-specific normalizer.
func NormalizeUsageJSON(protocol string, raw []byte) (NormalizedUsage, string, bool) {
	switch strings.ToUpper(strings.TrimSpace(protocol)) {
	case "API_STYLE_ANTHROPIC_MESSAGES", "ANTHROPIC", "ANTHROPIC_MESSAGES":
		return NormalizeAnthropicUsage(raw)
	case "API_STYLE_OPENAI_RESPONSES", "OPENAI_RESPONSES", "RESPONSES":
		return NormalizeOpenAIResponsesUsage(raw)
	case "API_STYLE_GEMINI", "GEMINI", "GOOGLE_GEMINI":
		return NormalizeGeminiUsage(raw)
	default:
		return NormalizeOpenAIChatUsage(raw)
	}
}

// NormalizedFromTotalPrompt converts AIGW's stored UsageReport token counters
// (where PromptTokens is total prompt including cached/created tokens) into
// mutually exclusive NormalizedUsage.
func NormalizedFromTotalPrompt(promptTokens, completionTokens, cachedInputTokens, cacheCreationTokens, cacheWrite1hTokens int64) NormalizedUsage {
	cr := maxInt64(cachedInputTokens, 0)
	cw := maxInt64(cacheCreationTokens, 0)
	cw1h := minInt64(maxInt64(cacheWrite1hTokens, 0), cw)
	in := maxInt64(promptTokens-cr-cw, 0)
	out := maxInt64(completionTokens, 0)
	return NormalizedUsage{
		Input:        in,
		Output:       out,
		CacheRead:    cr,
		CacheWrite:   cw,
		CacheWrite1h: cw1h,
	}
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func minInt64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}
