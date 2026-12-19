package aigw

import (
	"bytes"
	"encoding/json"
	"time"
)

const (
	maxSSELineBytes      = 256 * 1024
	maxSSEEventDataBytes = 256 * 1024
)

// SSEParseResult summarizes token accounting and token timing from an SSE stream.
type SSEParseResult struct {
	Usage        Usage
	FirstTokenAt time.Time
	LastTokenAt  time.Time
	EventsSeen   int
	SawDone      bool
}

// SSEParser incrementally parses W3C SSE events carrying OpenAI-compatible
// JSON chunks. It computes completion byte/token usage without storing prompt
// or completion text in memory.
type SSEParser struct {
	promptEst int64

	lineBuf []byte
	dataBuf []byte

	hasUsage            bool
	promptTokens        int64
	completionTokens    int64
	totalTokens         int64
	cachedInputTokens   int64
	cacheCreationTokens int64
	reasoningTokens     int64

	contentBytes int64
	eventsSeen   int
	sawDone      bool
	firstTokenAt time.Time
	lastTokenAt  time.Time
}

// NewSSEParser initializes a streaming usage parser from request body bytes
// without retaining the request payload.
func NewSSEParser(reqBody []byte) *SSEParser {
	var parsed struct {
		Messages json.RawMessage `json:"messages"`
		Input    json.RawMessage `json:"input"`
	}
	_ = json.Unmarshal(reqBody, &parsed)
	promptBytes := estimatedPromptTextBytes(parsed.Messages) + estimatedPromptTextBytes(parsed.Input)
	if promptBytes <= 0 {
		promptBytes = estimatedPromptTextBytes(reqBody)
	}
	promptEst := (promptBytes + 3) / 4
	return &SSEParser{
		promptEst: promptEst,
	}
}

// Feed consumes one upstream body chunk (arbitrary split boundaries).
func (p *SSEParser) Feed(chunk []byte) {
	if p == nil || len(chunk) == 0 {
		return
	}
	for len(chunk) > 0 {
		idx := bytes.IndexByte(chunk, '\n')
		if idx < 0 {
			p.appendLine(chunk)
			return
		}
		p.appendLine(chunk[:idx])
		p.processLine()
		p.lineBuf = p.lineBuf[:0]
		chunk = chunk[idx+1:]
	}
}

func (p *SSEParser) appendLine(part []byte) {
	rem := maxSSELineBytes - len(p.lineBuf)
	if rem <= 0 {
		return
	}
	if len(part) > rem {
		part = part[:rem]
	}
	p.lineBuf = append(p.lineBuf, part...)
}

func (p *SSEParser) processLine() {
	line := p.lineBuf
	if len(line) > 0 && line[len(line)-1] == '\r' {
		line = line[:len(line)-1]
	}
	if len(line) == 0 {
		p.dispatchEvent()
		p.dataBuf = p.dataBuf[:0]
		return
	}
	if line[0] == ':' {
		return
	}
	colon := bytes.IndexByte(line, ':')
	var field, val []byte
	if colon < 0 {
		field = line
	} else {
		field = line[:colon]
		val = line[colon+1:]
		if len(val) > 0 && val[0] == ' ' {
			val = val[1:]
		}
	}
	if string(field) == "data" {
		if len(p.dataBuf) > 0 && len(p.dataBuf) < maxSSEEventDataBytes {
			p.dataBuf = append(p.dataBuf, '\n')
		}
		rem := maxSSEEventDataBytes - len(p.dataBuf)
		if rem > 0 {
			if len(val) > rem {
				val = val[:rem]
			}
			p.dataBuf = append(p.dataBuf, val...)
		}
	}
}

func (p *SSEParser) dispatchEvent() {
	payload := bytes.TrimSpace(p.dataBuf)
	if len(payload) == 0 {
		return
	}
	if string(payload) == "[DONE]" {
		p.sawDone = true
		return
	}
	p.eventsSeen++

	var ev struct {
		Type    string `json:"type"`
		Choices []struct {
			Delta struct {
				Content          string `json:"content"`
				ReasoningContent string `json:"reasoning_content"`
				ToolCalls        []struct {
					Function struct {
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"delta"`
		} `json:"choices"`
		Usage *struct {
			PromptTokens        int64 `json:"prompt_tokens"`
			CompletionTokens    int64 `json:"completion_tokens"`
			TotalTokens         int64 `json:"total_tokens"`
			InputTokens         int64 `json:"input_tokens"`
			OutputTokens        int64 `json:"output_tokens"`
			PromptTokensDetails *struct {
				CachedTokens int64 `json:"cached_tokens"`
			} `json:"prompt_tokens_details"`
			CompletionTokensDetails *struct {
				ReasoningTokens int64 `json:"reasoning_tokens"`
			} `json:"completion_tokens_details"`
		} `json:"usage"`
		Delta   json.RawMessage `json:"delta"`
		Message *struct {
			Usage *struct {
				InputTokens              int64 `json:"input_tokens"`
				CacheReadInputTokens     int64 `json:"cache_read_input_tokens"`
				CacheCreationInputTokens int64 `json:"cache_creation_input_tokens"`
			} `json:"usage"`
		} `json:"message"`
		Response *struct {
			Usage *struct {
				InputTokens        int64 `json:"input_tokens"`
				OutputTokens       int64 `json:"output_tokens"`
				TotalTokens        int64 `json:"total_tokens"`
				InputTokensDetails *struct {
					CachedTokens int64 `json:"cached_tokens"`
				} `json:"input_tokens_details"`
				OutputTokensDetails *struct {
					ReasoningTokens int64 `json:"reasoning_tokens"`
				} `json:"output_tokens_details"`
			} `json:"usage"`
		} `json:"response"`
	}
	if err := json.Unmarshal(payload, &ev); err != nil {
		return
	}

	deltaLen := 0
	for _, ch := range ev.Choices {
		deltaLen += len(ch.Delta.Content) + len(ch.Delta.ReasoningContent)
		for _, tc := range ch.Delta.ToolCalls {
			deltaLen += len(tc.Function.Arguments)
		}
	}

	switch ev.Type {
	case "message_start":
		if ev.Message != nil && ev.Message.Usage != nil {
			u := ev.Message.Usage
			p.cachedInputTokens = u.CacheReadInputTokens
			p.cacheCreationTokens = u.CacheCreationInputTokens
			p.promptTokens = u.InputTokens + u.CacheReadInputTokens + u.CacheCreationInputTokens
			p.totalTokens = p.promptTokens + p.completionTokens
		}
	case "content_block_delta":
		var anthDelta struct {
			Text        string `json:"text"`
			Thinking    string `json:"thinking"`
			PartialJSON string `json:"partial_json"`
		}
		if json.Unmarshal(ev.Delta, &anthDelta) == nil {
			deltaLen += len(anthDelta.Text) + len(anthDelta.Thinking) + len(anthDelta.PartialJSON)
		}
	case "message_delta":
		if ev.Usage != nil {
			comp := ev.Usage.OutputTokens
			if comp == 0 {
				comp = ev.Usage.CompletionTokens
			}
			if comp > 0 || p.promptTokens > 0 {
				p.completionTokens = comp
				p.totalTokens = p.promptTokens + p.completionTokens
				p.hasUsage = true
			}
		}
	case "message_stop":
		p.sawDone = true
	case "response.output_text.delta", "response.reasoning_summary_text.delta", "response.reasoning_text.delta", "response.refusal.delta", "response.function_call_arguments.delta", "response.custom_tool_call_input.delta", "response.tool_search_call.arguments.delta":
		var deltaStr string
		if json.Unmarshal(ev.Delta, &deltaStr) == nil {
			deltaLen += len(deltaStr)
		}
	case "response.completed", "response.incomplete":
		p.sawDone = true
		if ev.Response != nil && ev.Response.Usage != nil {
			u := ev.Response.Usage
			total := u.TotalTokens
			if total == 0 {
				total = u.InputTokens + u.OutputTokens
			}
			if total > 0 || u.InputTokens > 0 || u.OutputTokens > 0 {
				p.hasUsage = true
				p.promptTokens = u.InputTokens
				p.completionTokens = u.OutputTokens
				p.totalTokens = total
				if u.InputTokensDetails != nil {
					p.cachedInputTokens = u.InputTokensDetails.CachedTokens
				}
				if u.OutputTokensDetails != nil {
					p.reasoningTokens = u.OutputTokensDetails.ReasoningTokens
				}
			}
		}
	}

	if deltaLen > 0 {
		p.contentBytes += int64(deltaLen)
		now := time.Now()
		if p.firstTokenAt.IsZero() {
			p.firstTokenAt = now
		}
		p.lastTokenAt = now
	}

	if ev.Type == "" && ev.Usage != nil {
		u := ev.Usage
		total := u.TotalTokens
		if total == 0 {
			total = u.PromptTokens + u.CompletionTokens
		}
		if total > 0 || u.PromptTokens > 0 || u.CompletionTokens > 0 {
			p.hasUsage = true
			p.promptTokens = u.PromptTokens
			p.completionTokens = u.CompletionTokens
			p.totalTokens = total
			if u.PromptTokensDetails != nil {
				p.cachedInputTokens = u.PromptTokensDetails.CachedTokens
			}
			if u.CompletionTokensDetails != nil {
				p.reasoningTokens = u.CompletionTokensDetails.ReasoningTokens
			}
		}
	}
}

// Finish flushes any trailing buffered data and returns final token accounting.
func (p *SSEParser) Finish(aborted bool) SSEParseResult {
	if p == nil {
		return SSEParseResult{Usage: Usage{Source: TokenUsageUnknown, PricingVersion: "m5-stream"}}
	}
	if len(p.lineBuf) > 0 {
		p.processLine()
		p.lineBuf = p.lineBuf[:0]
	}
	if len(p.dataBuf) > 0 {
		p.dispatchEvent()
		p.dataBuf = p.dataBuf[:0]
	}

	res := SSEParseResult{
		FirstTokenAt: p.firstTokenAt,
		LastTokenAt:  p.lastTokenAt,
		EventsSeen:   p.eventsSeen,
		SawDone:      p.sawDone,
	}
	switch {
	case p.hasUsage:
		res.Usage = Usage{
			PromptTokens:        p.promptTokens,
			CompletionTokens:    p.completionTokens,
			TotalTokens:         p.totalTokens,
			CachedInputTokens:   p.cachedInputTokens,
			CacheCreationTokens: p.cacheCreationTokens,
			ReasoningTokens:     p.reasoningTokens,
			Source:              TokenUsageUpstream,
			PricingVersion:      "m5-stream",
		}
	case p.contentBytes > 0 || p.eventsSeen > 0:
		comp := (p.contentBytes + 3) / 4
		if comp < 1 {
			comp = 1
		}
		prompt := p.promptTokens
		if prompt == 0 {
			prompt = p.promptEst
		}
		res.Usage = Usage{
			PromptTokens:     prompt,
			CompletionTokens: comp,
			TotalTokens:      prompt + comp,
			Source:           TokenUsageEstimated,
			PricingVersion:   "m5-stream",
		}
	case aborted:
		res.Usage = Usage{
			Source:         TokenUsageUnknown,
			PricingVersion: "m5-stream",
		}
	default:
		res.Usage = Usage{
			PromptTokens:     p.promptEst,
			CompletionTokens: 1,
			TotalTokens:      p.promptEst + 1,
			Source:           TokenUsageEstimated,
			PricingVersion:   "m5-stream",
		}
	}
	return res
}
