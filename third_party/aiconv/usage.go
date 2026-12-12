package aiconv

import "encoding/json"

// Chat prompt_tokens counts cached and newly written tokens.
// Anthropic input_tokens does not. Gemini promptTokenCount counts cached
// tokens and has no separate cache-write field, so a write survives only
// inside the prompt total and comes back as ordinary input.
func usageFromChat(raw json.RawMessage) Usage {
	if blank(raw) {
		return Usage{}
	}
	var u struct {
		PromptTokens        int `json:"prompt_tokens"`
		CompletionTokens    int `json:"completion_tokens"`
		PromptTokensDetails *struct {
			CachedTokens     int `json:"cached_tokens"`
			CacheWriteTokens int `json:"cache_write_tokens"`
		} `json:"prompt_tokens_details"`
		CompletionTokensDetails *struct {
			ReasoningTokens int `json:"reasoning_tokens"`
		} `json:"completion_tokens_details"`
		PromptCacheHitTokens     int `json:"prompt_cache_hit_tokens"`
		CachedTokens             int `json:"cached_tokens"`
		NumCachedTokens          int `json:"num_cached_tokens"`
		CacheReadInputTokens     int `json:"cache_read_input_tokens"`
		CacheCreationInputTokens int `json:"cache_creation_input_tokens"`
	}
	if json.Unmarshal(raw, &u) != nil {
		return Usage{}
	}
	out := Usage{Output: u.CompletionTokens}
	if d := u.PromptTokensDetails; d != nil {
		out.CacheRead, out.CacheWrite = d.CachedTokens, d.CacheWriteTokens
	}
	for _, n := range []int{u.PromptCacheHitTokens, u.CachedTokens, u.NumCachedTokens} {
		if out.CacheRead == 0 {
			out.CacheRead = n
		}
	}
	whole := true
	if out.CacheRead == 0 && out.CacheWrite == 0 {
		out.CacheRead, out.CacheWrite = u.CacheReadInputTokens, u.CacheCreationInputTokens
		whole = u.PromptTokens >= out.CacheRead+out.CacheWrite
	}
	out.Input = u.PromptTokens
	if whole {
		out.Input = max(u.PromptTokens-out.CacheRead-out.CacheWrite, 0)
	}
	if u.CompletionTokensDetails != nil {
		out.Reasoning = u.CompletionTokensDetails.ReasoningTokens
	}
	return out
}

func (u Usage) chat() map[string]any {
	in := u.Prompt()
	return map[string]any{
		"prompt_tokens":             in,
		"completion_tokens":         u.Output,
		"total_tokens":              in + u.Output,
		"prompt_tokens_details":     map[string]any{"cached_tokens": u.CacheRead, "cache_write_tokens": u.CacheWrite},
		"completion_tokens_details": map[string]any{"reasoning_tokens": u.Reasoning},
	}
}

func usageFromResponses(raw json.RawMessage) Usage {
	if blank(raw) {
		return Usage{}
	}
	var u struct {
		InputTokens        int `json:"input_tokens"`
		OutputTokens       int `json:"output_tokens"`
		InputTokensDetails struct {
			CachedTokens     int `json:"cached_tokens"`
			CacheWriteTokens int `json:"cache_write_tokens"`
		} `json:"input_tokens_details"`
		OutputTokensDetails struct {
			ReasoningTokens int `json:"reasoning_tokens"`
		} `json:"output_tokens_details"`
	}
	if json.Unmarshal(raw, &u) != nil {
		return Usage{}
	}
	d := u.InputTokensDetails
	return Usage{
		Input:      max(u.InputTokens-d.CachedTokens-d.CacheWriteTokens, 0),
		Output:     u.OutputTokens,
		CacheRead:  d.CachedTokens,
		CacheWrite: d.CacheWriteTokens,
		Reasoning:  u.OutputTokensDetails.ReasoningTokens,
	}
}

func (u Usage) responses() map[string]any {
	in := u.Prompt()
	return map[string]any{
		"input_tokens":          in,
		"output_tokens":         u.Output,
		"total_tokens":          in + u.Output,
		"input_tokens_details":  map[string]any{"cached_tokens": u.CacheRead, "cache_write_tokens": u.CacheWrite},
		"output_tokens_details": map[string]any{"reasoning_tokens": u.Reasoning},
	}
}

func usageFromAnthropic(raw json.RawMessage) Usage {
	if blank(raw) {
		return Usage{}
	}
	var u struct {
		InputTokens              int `json:"input_tokens"`
		OutputTokens             int `json:"output_tokens"`
		CacheReadInputTokens     int `json:"cache_read_input_tokens"`
		CacheCreationInputTokens int `json:"cache_creation_input_tokens"`
		CacheCreation            *struct {
			Ephemeral5m int `json:"ephemeral_5m_input_tokens"`
			Ephemeral1h int `json:"ephemeral_1h_input_tokens"`
		} `json:"cache_creation"`
		OutputTokensDetails *struct {
			ThinkingTokens int `json:"thinking_tokens"`
		} `json:"output_tokens_details"`
	}
	if json.Unmarshal(raw, &u) != nil {
		return Usage{}
	}
	out := Usage{
		Input:      u.InputTokens,
		Output:     u.OutputTokens,
		CacheRead:  u.CacheReadInputTokens,
		CacheWrite: u.CacheCreationInputTokens,
	}
	if c := u.CacheCreation; c != nil {
		if out.CacheWrite == 0 {
			out.CacheWrite = c.Ephemeral5m + c.Ephemeral1h
		}
		out.CacheWrite1h = c.Ephemeral1h
	}
	if u.OutputTokensDetails != nil {
		out.Reasoning = u.OutputTokensDetails.ThinkingTokens
	}
	return out
}

func (u Usage) anthropic() map[string]any {
	out := map[string]any{
		"input_tokens":                u.Input,
		"output_tokens":               u.Output,
		"cache_read_input_tokens":     u.CacheRead,
		"cache_creation_input_tokens": u.CacheWrite,
	}
	if u.CacheWrite1h > 0 || u.CacheWrite > 0 {
		h := u.CacheWrite1h
		if h > u.CacheWrite {
			h = u.CacheWrite
		}
		out["cache_creation"] = map[string]any{
			"ephemeral_5m_input_tokens": u.CacheWrite - h,
			"ephemeral_1h_input_tokens": h,
		}
	}
	if u.Reasoning > 0 {
		out["output_tokens_details"] = map[string]any{"thinking_tokens": u.Reasoning}
	}
	return out
}

func usageFromGemini(raw json.RawMessage) Usage {
	if blank(raw) {
		return Usage{}
	}
	var u struct {
		Prompt     int `json:"promptTokenCount"`
		Candidates int `json:"candidatesTokenCount"`
		Thoughts   int `json:"thoughtsTokenCount"`
		Cached     int `json:"cachedContentTokenCount"`
	}
	if json.Unmarshal(raw, &u) != nil {
		return Usage{}
	}
	return Usage{
		Input:     max(u.Prompt-u.Cached, 0),
		Output:    u.Candidates + u.Thoughts,
		CacheRead: u.Cached,
		Reasoning: u.Thoughts,
	}
}

func (u Usage) gemini() map[string]any {
	out := map[string]any{
		"promptTokenCount":     u.Prompt(),
		"candidatesTokenCount": max(u.Output-u.Reasoning, 0),
		"totalTokenCount":      u.Prompt() + u.Output,
	}
	if u.CacheRead > 0 {
		out["cachedContentTokenCount"] = u.CacheRead
	}
	if u.Reasoning > 0 {
		out["thoughtsTokenCount"] = u.Reasoning
	}
	return out
}
