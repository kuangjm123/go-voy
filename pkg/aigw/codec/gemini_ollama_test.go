package codec

import (
	"encoding/json"
	nethttp "net/http"
	"strings"
	"testing"
)

func TestGeminiAndOllamaProtocolSupport(t *testing.T) {
	if p := ParseProtocol("API_STYLE_GEMINI"); p != ProtocolGemini {
		t.Fatalf("ParseProtocol gemini = %q", p)
	}
	if p := ParseProtocol("ollama"); p != ProtocolOllama {
		t.Fatalf("ParseProtocol ollama = %q", p)
	}
	if got := DefaultPathForModel(ProtocolGemini, "gemini-2.5-pro", true); got != "/v1beta/models/gemini-2.5-pro:streamGenerateContent" {
		t.Fatalf("unexpected gemini stream path: %q", got)
	}
	if got := DefaultPath(ProtocolOllama); got != "/api/chat" {
		t.Fatalf("unexpected ollama path: %q", got)
	}

	// Verify Gemini auth header injection strips downstream auth and sets X-Goog-Api-Key.
	h := nethttp.Header{"Authorization": []string{"Bearer vk_12345.secret"}}
	ApplyUpstreamAuth(ProtocolGemini, "gemini", "goog-key-123", h)
	if h.Get("Authorization") != "" || h.Get("X-Goog-Api-Key") != "goog-key-123" {
		t.Fatalf("unexpected gemini headers: %+v", h)
	}

	// Convert OpenAI Chat request -> Gemini and Ollama request bodies.
	openAIBody := []byte(`{"model":"gpt-4o","messages":[{"role":"user","content":"hello"}]}`)
	gemReq, err := EncodeUpstreamRequest(ProtocolOpenAIChat, ProtocolGemini, openAIBody, "gemini-2.5-flash")
	if err != nil {
		t.Fatalf("Chat -> Gemini failed: %v", err)
	}
	if !strings.Contains(string(gemReq), `"contents"`) {
		t.Fatalf("expected Gemini contents payload, got %s", string(gemReq))
	}

	olReq, err := EncodeUpstreamRequest(ProtocolOpenAIChat, ProtocolOllama, openAIBody, "llama3.2")
	if err != nil {
		t.Fatalf("Chat -> Ollama failed: %v", err)
	}
	if !strings.Contains(string(olReq), `"llama3.2"`) {
		t.Fatalf("expected Ollama model llama3.2, got %s", string(olReq))
	}
}

func TestEnsureOpenAIStreamIncludeUsageAndFineGrainedUsage(t *testing.T) {
	streamBody := []byte(`{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	out, err := EncodeUpstreamRequest(ProtocolOpenAIChat, ProtocolOpenAIChat, streamBody, "")
	if err != nil {
		t.Fatalf("EncodeUpstreamRequest: %v", err)
	}
	var obj map[string]any
	if err := json.Unmarshal(out, &obj); err != nil {
		t.Fatal(err)
	}
	so, ok := obj["stream_options"].(map[string]any)
	if !ok || so["include_usage"] != true {
		t.Fatalf("expected stream_options.include_usage=true, got %s", string(out))
	}

	// Preserve fine-grained cached & reasoning tokens from OpenAI Chat reply.
	reply := []byte(`{
		"id":"chatcmpl-1","object":"chat.completion","model":"o3",
		"choices":[{"index":0,"message":{"role":"assistant","content":"42"},"finish_reason":"stop"}],
		"usage":{
			"prompt_tokens":1000,
			"completion_tokens":300,
			"total_tokens":1300,
			"prompt_tokens_details":{"cached_tokens":600},
			"completion_tokens_details":{"reasoning_tokens":200}
		}
	}`)
	tc := ExtractReplyUsage(ProtocolOpenAIChat, 200, reply)
	if !tc.Found || tc.PromptTokens != 1000 || tc.CompletionTokens != 300 || tc.CachedInputTokens != 600 || tc.ReasoningTokens != 200 {
		t.Fatalf("unexpected fine-grained TokenCounts: %+v", tc)
	}

	// Cross-protocol error body translation (Anthropic error -> OpenAI error).
	anthErr := []byte(`{"type":"error","error":{"type":"rate_limit_error","message":"too many requests"}}`)
	convertedErr, _, err := ConvertReply(ProtocolAnthropicMessages, ProtocolOpenAIChat, 429, anthErr)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(convertedErr), `"too many requests"`) || !strings.Contains(string(convertedErr), `"code"`) {
		t.Fatalf("unexpected translated error body: %s", string(convertedErr))
	}
}
