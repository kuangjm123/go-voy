package codec

import (
	"encoding/json"
	nethttp "net/http"
	"strings"
	"testing"
)

func TestEncodeUpstreamRequestCrossProtocol(t *testing.T) {
	openAIReq := []byte(`{"model":"gpt-4o","messages":[{"role":"system","content":"be brief"},{"role":"user","content":"hello"}],"max_tokens":128}`)

	anthBody, err := EncodeUpstreamRequest(ProtocolOpenAIChat, ProtocolAnthropicMessages, openAIReq, "claude-3-5-sonnet")
	if err != nil {
		t.Fatalf("Chat -> Anthropic: %v", err)
	}
	var anth map[string]any
	if err := json.Unmarshal(anthBody, &anth); err != nil {
		t.Fatalf("unmarshal anthropic body: %v", err)
	}
	if anth["model"] != "claude-3-5-sonnet" {
		t.Fatalf("expected rewritten model claude-3-5-sonnet, got %v", anth["model"])
	}
	if anth["system"] != "be brief" {
		t.Fatalf("expected system 'be brief', got %v", anth["system"])
	}

	respBody, err := EncodeUpstreamRequest(ProtocolOpenAIChat, ProtocolOpenAIResponses, openAIReq, "gpt-4.1")
	if err != nil {
		t.Fatalf("Chat -> Responses: %v", err)
	}
	var respMap map[string]any
	if err := json.Unmarshal(respBody, &respMap); err != nil {
		t.Fatalf("unmarshal responses body: %v", err)
	}
	if respMap["model"] != "gpt-4.1" {
		t.Fatalf("expected model gpt-4.1, got %v", respMap["model"])
	}
	if respMap["instructions"] != "be brief" {
		t.Fatalf("expected instructions 'be brief', got %v", respMap["instructions"])
	}

	// Same protocol minimal payload fast-path preserves fields without requiring messages.
	minimal := []byte(`{"model":"gpt-4o"}`)
	same, err := EncodeUpstreamRequest(ProtocolOpenAIChat, ProtocolOpenAIChat, minimal, "gpt-4o-mini")
	if err != nil {
		t.Fatalf("same-protocol fast path failed: %v", err)
	}
	if !strings.Contains(string(same), `"gpt-4o-mini"`) {
		t.Fatalf("expected rewritten model in same-protocol fast path, got %s", same)
	}
}

func TestConvertReplyAndCanonicalUsage(t *testing.T) {
	anthReply := []byte(`{
		"id":"msg_123",
		"type":"message",
		"role":"assistant",
		"model":"claude-3-5-sonnet",
		"content":[{"type":"text","text":"Hi there!"}],
		"stop_reason":"end_turn",
		"usage":{"input_tokens":15,"output_tokens":7,"cache_read_input_tokens":5}
	}`)
	converted, tc, err := ConvertReply(ProtocolAnthropicMessages, ProtocolOpenAIChat, 200, anthReply)
	if err != nil {
		t.Fatalf("ConvertReply Anthropic -> Chat: %v", err)
	}
	if !tc.Found || tc.PromptTokens != 20 || tc.CompletionTokens != 7 || tc.TotalTokens != 27 {
		t.Fatalf("unexpected canonical usage: %+v", tc)
	}
	var out struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(converted, &out); err != nil {
		t.Fatalf("unmarshal converted chat reply: %v", err)
	}
	if len(out.Choices) != 1 || out.Choices[0].Message.Content != "Hi there!" || out.Choices[0].FinishReason != "stop" {
		t.Fatalf("unexpected converted chat choices: %+v", out.Choices)
	}
	if out.Usage.PromptTokens != 20 || out.Usage.CompletionTokens != 7 {
		t.Fatalf("unexpected converted usage: %+v", out.Usage)
	}
}

func TestStreamAdapterIncrementalAnthropicToChat(t *testing.T) {
	sa := NewStreamAdapter(ProtocolAnthropicMessages, ProtocolOpenAIChat)
	defer sa.Close()

	chunk1 := []byte("event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"model\":\"claude-3-5-sonnet\",\"usage\":{\"input_tokens\":10}}}\n\n" +
		"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n" +
		"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Hello\"}}\n\n")

	out1, err := sa.Transform(chunk1, false)
	if err != nil {
		t.Fatalf("Transform chunk1: %v", err)
	}
	if !strings.Contains(string(out1), `"Hello"`) || !strings.Contains(string(out1), `"chat.completion.chunk"`) {
		t.Fatalf("expected immediate OpenAI chunk with Hello, got %q", out1)
	}

	chunk2 := []byte("event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":4}}\n\n" +
		"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
	out2, err := sa.Transform(chunk2, true)
	if err != nil {
		t.Fatalf("Transform chunk2 endStream: %v", err)
	}
	if !strings.Contains(string(out2), `[DONE]`) {
		t.Fatalf("expected [DONE] terminator, got %q", out2)
	}
}

func TestDetectProtocolAndApplyUpstreamAuth(t *testing.T) {
	h := make(nethttp.Header)
	h.Set("Authorization", "Bearer vk_test1.secret")
	h.Set("X-Api-Key", "legacy")

	if got := DetectDownstreamProtocol("/v1/messages", h.Get); got != ProtocolAnthropicMessages {
		t.Fatalf("expected Anthropic for /v1/messages, got %s", got)
	}
	if got := DetectDownstreamProtocol("/v1/responses", h.Get); got != ProtocolOpenAIResponses {
		t.Fatalf("expected Responses for /v1/responses, got %s", got)
	}

	ApplyUpstreamAuth(ProtocolAnthropicMessages, "anthropic", "sk-ant-real", h)
	if h.Get("Authorization") != "" {
		t.Fatalf("expected client Authorization stripped")
	}
	if h.Get("X-Api-Key") != "sk-ant-real" || h.Get("Anthropic-Version") != DefaultAnthropicVersion {
		t.Fatalf("unexpected Anthropic headers: %+v", h)
	}

	ApplyUpstreamAuth(ProtocolOpenAIChat, "azure-openai", "az-key", h)
	if h.Get("Api-Key") != "az-key" || h.Get("X-Api-Key") != "" {
		t.Fatalf("unexpected Azure headers: %+v", h)
	}
}
