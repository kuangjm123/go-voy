package aigw

import "testing"

func TestBaseURLPolicySSRFAndAllowlist(t *testing.T) {
	pol := BaseURLPolicy{
		AllowedDomains:  []string{"api.openai.com", "*.openai.azure.com"},
		BlockPrivateIPs: true,
	}

	valid := []string{
		"https://api.openai.com",
		"https://my-resource.openai.azure.com",
	}
	for _, u := range valid {
		if err := pol.Validate(u); err != nil {
			t.Fatalf("expected valid URL %q, got error: %v", u, err)
		}
	}

	invalid := []string{
		"http://api.openai.com",
		"https://api.openai.com/v1",
		"https://api.openai.com?foo=bar",
		"https://evil-openai.azure.com",
		"https://openai.azure.com",
		"https://localhost",
		"https://127.0.0.1",
		"https://169.254.169.254",
		"https://10.0.0.5",
		"https://metadata.google.internal",
		"https://unknown-provider.example.com",
	}
	for _, u := range invalid {
		if err := pol.Validate(u); err == nil {
			t.Fatalf("expected URL %q to be rejected", u)
		}
	}
}

func TestParseChatCompletionsBodyCustomLimits(t *testing.T) {
	deep := `{"model":"gpt-4o","a":{"b":{"c":{"d":1}}}}`
	if _, err := ParseChatCompletionsBodyWithLimits("application/json", []byte(deep), 3, 64); err == nil {
		t.Fatal("expected JSON nesting depth error for depth > 3")
	}

	longModel := `{"model":"very-long-model-name-exceeding-limit"}`
	if _, err := ParseChatCompletionsBodyWithLimits("application/json", []byte(longModel), 16, 10); err == nil {
		t.Fatal("expected model length error")
	}
}
