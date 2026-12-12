package aigw

import "testing"

func TestEstimateAndExtractOpenAIUsage(t *testing.T) {
	body := []byte(`{"model":"gpt-4o","max_tokens":200,"messages":[{"role":"user","content":"hello world"}]}`)
	est := EstimateRequestTokens(body, EstimationCharsDiv4, 1024)
	if est <= 200 {
		t.Fatalf("expected prompt + 200 > 200, got %d", est)
	}
	estMaxOnly := EstimateRequestTokens(body, EstimationMaxTokensOnly, 1024)
	if estMaxOnly != 200 {
		t.Fatalf("EstimationMaxTokensOnly = %d, want 200", estMaxOnly)
	}

	u := ExtractOpenAIUsage(200, []byte(`{"usage":{"prompt_tokens":10,"completion_tokens":20,"total_tokens":30}}`), true)
	if u.Source != TokenUsageUpstream || u.TotalTokens != 30 {
		t.Fatalf("unexpected upstream usage: %+v", u)
	}

	uEst := ExtractOpenAIUsage(200, []byte(`{"choices":[{"text":"hi"}]}`), true)
	if uEst.Source != TokenUsageEstimated || uEst.TotalTokens <= 0 {
		t.Fatalf("expected ESTIMATED usage, got %+v", uEst)
	}

	uUnk := ExtractOpenAIUsage(504, nil, true)
	if uUnk.Source != TokenUsageUnknown {
		t.Fatalf("expected UNKNOWN usage on billable timeout, got %+v", uUnk)
	}
}
