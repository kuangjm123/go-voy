package aigw

import (
	"encoding/json"
	"io"
	"strings"
	"testing"

	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/secret"
)

func TestOpenAIAdapterRewriteAndStreamReject(t *testing.T) {
	// Valid body parsing
	meta, err := ParseChatCompletionsBody("application/json; charset=utf-8", []byte(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`))
	if err != nil || meta.Model != "gpt-4o" || meta.Stream {
		t.Fatalf("ParseChatCompletionsBody = %+v, err=%v", meta, err)
	}

	// Stream=true detected
	metaStream, err := ParseChatCompletionsBody("application/json", []byte(`{"model":"gpt-4o","stream":true,"messages":[]}`))
	if err != nil || !metaStream.Stream {
		t.Fatalf("expected stream=true, got %+v err=%v", metaStream, err)
	}

	// Invalid bodies rejected
	invalidBodies := []struct {
		ct   string
		body string
	}{
		{"text/plain", `{"model":"gpt-4o"}`},
		{"application/json", ``},
		{"application/json", `{bad json`},
		{"application/json", `{"messages":[]}`},
		{"application/json", `{"model":""}`},
		{"application/json", `{"model":"` + strings.Repeat("a", 200) + `"}`},
		{"application/json", strings.Repeat("[", 40) + strings.Repeat("]", 40)},
	}
	for _, tc := range invalidBodies {
		if _, err := ParseChatCompletionsBody(tc.ct, []byte(tc.body)); err == nil {
			t.Fatalf("expected error for ct=%q body=%q", tc.ct, tc.body)
		}
	}

	// BuildUpstreamAttemptRequest strips downstream auth, rewrites model, injects SDS key
	secrets := secret.NewStore()
	if err := secrets.Sync("v1", []secret.Entry{
		{Name: "cred/openai-1", Kind: secret.KindGeneric, Generic: []byte("sk-real-provider-key")},
	}); err != nil {
		t.Fatal(err)
	}

	req := &voyhttp.Request{
		Method: "POST",
		Path:   "/v1/chat/completions",
		Host:   "gateway.local",
		Headers: voyhttp.HeaderMap{
			"Content-Type":  []string{"application/json"},
			"Authorization": []string{"Bearer vk_client_secret"},
			"X-Api-Key":     []string{"client-key"},
		},
		Body: []byte(`{"model":"gpt-4o","temperature":0.2,"messages":[{"role":"user","content":"hello"}]}`),
	}
	cand := AttemptCandidate{
		Cluster:          "c_openai",
		Provider:         "openai",
		BaseURL:          "https://api.openai.com",
		CredentialSecret: "cred/openai-1",
		UpstreamModel:    "gpt-4o-2024-08-06",
	}

	outreq, err := BuildUpstreamAttemptRequest(req, secrets, cand, "gpt-4o", RouteRewriteConfig{}, 1, "idem-123", "api.openai.com")
	if err != nil {
		t.Fatalf("BuildUpstreamAttemptRequest: %v", err)
	}
	if outreq.Header.Get("Authorization") != "Bearer sk-real-provider-key" {
		t.Fatalf("Authorization = %q, want provider key", outreq.Header.Get("Authorization"))
	}
	if outreq.Header.Get("X-Api-Key") != "" {
		t.Fatalf("X-Api-Key was not stripped")
	}
	if outreq.Header.Get("Idempotency-Key") != "idem-123" {
		t.Fatalf("Idempotency-Key = %q, want idem-123", outreq.Header.Get("Idempotency-Key"))
	}
	if outreq.Header.Get("Accept-Encoding") != "identity" {
		t.Fatalf("Accept-Encoding = %q, want identity", outreq.Header.Get("Accept-Encoding"))
	}

	rewrittenBytes, _ := io.ReadAll(outreq.Body)
	var parsed map[string]any
	if err := json.Unmarshal(rewrittenBytes, &parsed); err != nil {
		t.Fatal(err)
	}
	if parsed["model"] != "gpt-4o-2024-08-06" || parsed["temperature"] != 0.2 {
		t.Fatalf("unexpected rewritten body: %s", rewrittenBytes)
	}
}
