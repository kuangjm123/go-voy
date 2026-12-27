package aigw

import (
	"encoding/json"
	"strings"
	"unicode/utf8"
)

// MaxUserPromptRunes caps the user prompt stored on UsageReport so usage rows
// remain bounded while preserving full context for typical requests.
const MaxUserPromptRunes = 4096

// ExtractUserPrompt extracts the latest user prompt text from a JSON AI request
// body across OpenAI Chat Completions, OpenAI Responses, Anthropic Messages,
// Google Gemini, and Ollama/legacy prompt payloads.
func ExtractUserPrompt(body []byte) string {
	if len(body) == 0 {
		return ""
	}
	var raw map[string]any
	if err := json.Unmarshal(body, &raw); err != nil {
		return ""
	}

	// 1. OpenAI Chat Completions / Anthropic Messages / Ollama /api/chat ("messages")
	if msgs, ok := raw["messages"].([]any); ok && len(msgs) > 0 {
		if prompt := extractLastUserFromMessages(msgs); prompt != "" {
			return TruncateUserPrompt(prompt)
		}
	}

	// 2. OpenAI Responses API ("input")
	if input, ok := raw["input"]; ok && input != nil {
		if prompt := extractFromResponsesInput(input); prompt != "" {
			return TruncateUserPrompt(prompt)
		}
	}

	// 3. Google Gemini ("contents")
	if contents, ok := raw["contents"].([]any); ok && len(contents) > 0 {
		if prompt := extractLastUserFromGeminiContents(contents); prompt != "" {
			return TruncateUserPrompt(prompt)
		}
	}

	// 4. Legacy completions / Ollama /api/generate ("prompt")
	if promptVal, ok := raw["prompt"]; ok && promptVal != nil {
		switch v := promptVal.(type) {
		case string:
			if s := strings.TrimSpace(v); s != "" {
				return TruncateUserPrompt(s)
			}
		case []any:
			var parts []string
			for _, item := range v {
				if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
					parts = append(parts, s)
				}
			}
			if len(parts) > 0 {
				return TruncateUserPrompt(strings.Join(parts, "\n"))
			}
		}
	}

	return ""
}

func extractLastUserFromMessages(msgs []any) string {
	for i := len(msgs) - 1; i >= 0; i-- {
		mm, ok := msgs[i].(map[string]any)
		if !ok {
			continue
		}
		role, _ := mm["role"].(string)
		if !strings.EqualFold(role, "user") {
			continue
		}
		if text := extractMessageContent(mm["content"]); text != "" {
			return text
		}
	}
	return ""
}

func extractFromResponsesInput(input any) string {
	switch v := input.(type) {
	case string:
		return strings.TrimSpace(v)
	case []any:
		for i := len(v) - 1; i >= 0; i-- {
			item, ok := v[i].(map[string]any)
			if !ok {
				if s, ok := v[i].(string); ok && strings.TrimSpace(s) != "" {
					return strings.TrimSpace(s)
				}
				continue
			}
			role, _ := item["role"].(string)
			if role != "" && !strings.EqualFold(role, "user") {
				continue
			}
			if text := extractMessageContent(item["content"]); text != "" {
				return text
			}
			if text, _ := item["text"].(string); strings.TrimSpace(text) != "" {
				return strings.TrimSpace(text)
			}
		}
	}
	return ""
}

func extractLastUserFromGeminiContents(contents []any) string {
	for i := len(contents) - 1; i >= 0; i-- {
		cm, ok := contents[i].(map[string]any)
		if !ok {
			continue
		}
		role, _ := cm["role"].(string)
		if role != "" && !strings.EqualFold(role, "user") {
			continue
		}
		parts, ok := cm["parts"].([]any)
		if !ok {
			continue
		}
		var texts []string
		for _, p := range parts {
			pm, ok := p.(map[string]any)
			if !ok {
				continue
			}
			if txt, _ := pm["text"].(string); strings.TrimSpace(txt) != "" {
				texts = append(texts, txt)
			}
		}
		if len(texts) > 0 {
			return strings.TrimSpace(strings.Join(texts, "\n"))
		}
	}
	return ""
}

func extractMessageContent(content any) string {
	switch c := content.(type) {
	case string:
		return strings.TrimSpace(c)
	case []any:
		var parts []string
		for _, block := range c {
			bm, ok := block.(map[string]any)
			if !ok {
				continue
			}
			bt, _ := bm["type"].(string)
			switch strings.ToLower(bt) {
			case "", "text", "input_text":
				if txt, _ := bm["text"].(string); strings.TrimSpace(txt) != "" {
					parts = append(parts, txt)
				}
			}
		}
		return strings.TrimSpace(strings.Join(parts, "\n"))
	}
	return ""
}

// TruncateUserPrompt trims whitespace and truncates s cleanly on a UTF-8 rune
// boundary to MaxUserPromptRunes.
func TruncateUserPrompt(s string) string {
	s = strings.TrimSpace(s)
	if s == "" || utf8.RuneCountInString(s) <= MaxUserPromptRunes {
		return s
	}
	runes := []rune(s)
	return string(runes[:MaxUserPromptRunes]) + "…"
}
