package aigw

import "testing"

func TestSSEParserOpenAIChatAnthropicAndResponses(t *testing.T) {
	// 1. OpenAI Chat SSE with usage.
	reqOpenAI := []byte(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`)
	p1 := NewSSEParser(reqOpenAI)
	p1.Feed([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"Hello\"}}]}\n\n"))
	p1.Feed([]byte("data: {\"usage\":{\"prompt_tokens\":11,\"completion_tokens\":5,\"total_tokens\":16}}\n\ndata: [DONE]\n\n"))
	res1 := p1.Finish(false)
	if res1.Usage.Source != TokenUsageUpstream || res1.Usage.PromptTokens != 11 || res1.Usage.CompletionTokens != 5 || !res1.SawDone {
		t.Fatalf("unexpected OpenAI SSE result: %+v", res1)
	}

	// 2. Anthropic Messages SSE: message_start carries input+cache tokens, message_delta carries output_tokens.
	p2 := NewSSEParser(reqOpenAI)
	p2.Feed([]byte("event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":10,\"cache_read_input_tokens\":4}}}\n\n"))
	p2.Feed([]byte("event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"world!\"}}\n\n"))
	p2.Feed([]byte("event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":7}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"))
	res2 := p2.Finish(false)
	if res2.Usage.Source != TokenUsageUpstream || res2.Usage.PromptTokens != 14 || res2.Usage.CompletionTokens != 7 || res2.Usage.TotalTokens != 21 || !res2.SawDone {
		t.Fatalf("unexpected Anthropic SSE result: %+v", res2)
	}

	// 3. Aborted Anthropic SSE before message_delta keeps upstream prompt_tokens and estimates completion.
	p3 := NewSSEParser(reqOpenAI)
	p3.Feed([]byte("event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":12}}}\n\n"))
	p3.Feed([]byte("event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"partial chunk\"}}\n\n"))
	res3 := p3.Finish(true)
	if res3.Usage.Source != TokenUsageEstimated || res3.Usage.PromptTokens != 12 || res3.Usage.CompletionTokens < 1 {
		t.Fatalf("unexpected aborted Anthropic SSE result: %+v", res3)
	}

	// 4. OpenAI Responses SSE: response.output_text.delta + response.completed usage.
	p4 := NewSSEParser([]byte(`{"model":"gpt-4.1","input":"hi"}`))
	p4.Feed([]byte("event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"resp ok\"}\n\n"))
	p4.Feed([]byte("event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":8,\"output_tokens\":3,\"total_tokens\":11}}}\n\n"))
	res4 := p4.Finish(false)
	if res4.Usage.Source != TokenUsageUpstream || res4.Usage.PromptTokens != 8 || res4.Usage.CompletionTokens != 3 || res4.Usage.TotalTokens != 11 || !res4.SawDone {
		t.Fatalf("unexpected Responses SSE result: %+v", res4)
	}
}
