package aigw

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestExtractUserPromptMultiProtocol(t *testing.T) {
	cases := []struct {
		name string
		body string
		want string
	}{
		{
			name: "openai_chat_string",
			body: `{"model":"gpt-4o","messages":[{"role":"system","content":"sys"},{"role":"user","content":"first"},{"role":"assistant","content":"reply"},{"role":"user","content":"帮我写一个排序算法"}]}`,
			want: "帮我写一个排序算法",
		},
		{
			name: "anthropic_blocks",
			body: `{"model":"claude-3-5-sonnet","messages":[{"role":"user","content":[{"type":"text","text":"Part A"},{"type":"image","source":{}},{"type":"text","text":"Part B"}]}]}`,
			want: "Part A\nPart B",
		},
		{
			name: "openai_responses_string",
			body: `{"model":"gpt-4.1","input":"Summarize this report"}`,
			want: "Summarize this report",
		},
		{
			name: "openai_responses_array",
			body: `{"model":"gpt-4.1","input":[{"role":"user","content":[{"type":"input_text","text":"Hello responses"}]}]}`,
			want: "Hello responses",
		},
		{
			name: "gemini_contents",
			body: `{"contents":[{"role":"user","parts":[{"text":"解释量子纠缠"}]}]}`,
			want: "解释量子纠缠",
		},
		{
			name: "ollama_generate_prompt",
			body: `{"model":"llama3","prompt":"Why is the sky blue?"}`,
			want: "Why is the sky blue?",
		},
		{
			name: "invalid_json",
			body: `{bad`,
			want: "",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ExtractUserPrompt([]byte(tc.body)); got != tc.want {
				t.Fatalf("ExtractUserPrompt() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestTruncateUserPromptUTF8(t *testing.T) {
	long := strings.Repeat("你", MaxUserPromptRunes+50)
	got := TruncateUserPrompt(long)
	if !utf8.ValidString(got) {
		t.Fatal("truncated string is not valid UTF-8")
	}
	if !strings.HasSuffix(got, "…") {
		t.Fatal("expected ellipsis suffix")
	}
	if utf8.RuneCountInString(got) != MaxUserPromptRunes+1 {
		t.Fatalf("rune count = %d, want %d", utf8.RuneCountInString(got), MaxUserPromptRunes+1)
	}
}
