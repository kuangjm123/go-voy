package aigw

import "testing"

func TestSSEParserOneByteChunksUpstreamUsageAndPrivacy(t *testing.T) {
	reqBody := []byte(`{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"SECRET_PROMPT_TEXT"}]}`)
	p := NewSSEParser(reqBody)

	stream := ": keepalive comment\r\n" +
		"\r\n" +
		"data: {\"choices\":[{\"delta\":{\"content\":\"Hello\"}}]}\r\n\r\n" +
		"data: {\"choices\":[{\"delta\":{\"content\":\" SECRET_COMPLETION\"}}]}\n\n" +
		"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":8,\"total_tokens\":20}}\r\n\r\n" +
		"data: [DONE]\r\n\r\n"

	// Feed 1 byte at a time to verify arbitrary chunk boundary handling.
	for i := 0; i < len(stream); i++ {
		p.Feed([]byte{stream[i]})
	}

	res := p.Finish(false)
	if !res.SawDone {
		t.Fatal("expected SawDone=true")
	}
	if res.EventsSeen != 3 {
		t.Fatalf("EventsSeen = %d, want 3", res.EventsSeen)
	}
	if res.FirstTokenAt.IsZero() || res.LastTokenAt.IsZero() {
		t.Fatalf("expected token timestamps to be populated: first=%v last=%v", res.FirstTokenAt, res.LastTokenAt)
	}
	if res.Usage.Source != TokenUsageUpstream {
		t.Fatalf("Usage.Source = %q, want %q", res.Usage.Source, TokenUsageUpstream)
	}
	if res.Usage.PromptTokens != 12 || res.Usage.CompletionTokens != 8 || res.Usage.TotalTokens != 20 {
		t.Fatalf("unexpected usage: %+v", res.Usage)
	}
	if len(p.dataBuf) != 0 || len(p.lineBuf) != 0 {
		t.Fatalf("expected internal buffers drained after Finish")
	}
}

func TestSSEParserEstimatedAndUnknownAbort(t *testing.T) {
	reqBody := []byte(`{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"hi"}]}`)

	// Missing usage block -> ESTIMATED from accumulated completion bytes.
	p1 := NewSSEParser(reqBody)
	p1.Feed([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"abcdef\"}}]}\n\n"))
	r1 := p1.Finish(true)
	if r1.Usage.Source != TokenUsageEstimated {
		t.Fatalf("partial stream without usage: Source = %q, want %q", r1.Usage.Source, TokenUsageEstimated)
	}
	if r1.Usage.CompletionTokens < 1 || r1.Usage.TotalTokens <= r1.Usage.PromptTokens {
		t.Fatalf("expected positive estimated tokens: %+v", r1.Usage)
	}

	// Zero events received before abort -> UNKNOWN (never zero-cost FREE).
	p2 := NewSSEParser(reqBody)
	r2 := p2.Finish(true)
	if r2.Usage.Source != TokenUsageUnknown {
		t.Fatalf("zero-content aborted stream: Source = %q, want %q", r2.Usage.Source, TokenUsageUnknown)
	}
}
