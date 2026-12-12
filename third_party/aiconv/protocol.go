package aiconv

import (
	"fmt"
	"strings"
)

// Protocol is a wire API this package speaks.
type Protocol string

const (
	Chat      Protocol = "chat"      // OpenAI Chat Completions
	Responses Protocol = "responses" // OpenAI Responses
	Anthropic Protocol = "anthropic" // Anthropic Messages
	Gemini    Protocol = "gemini"    // Google Gemini generateContent
	Ollama    Protocol = "ollama"    // Ollama /api/chat and /api/generate
)

// Parse reads a protocol name. Aliases are accepted, in any case.
func Parse(name string) (Protocol, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "chat", "openai", "openai-chat", "chat-completions", "chat.completions":
		return Chat, nil
	case "responses", "openai-responses":
		return Responses, nil
	case "anthropic", "messages", "claude":
		return Anthropic, nil
	case "gemini", "google":
		return Gemini, nil
	case "ollama", "ollama-chat":
		return Ollama, nil
	default:
		return "", fmt.Errorf("aiconv: unknown protocol %q (chat, responses, anthropic, gemini, ollama)", name)
	}
}

func (p Protocol) String() string { return string(p) }

func canonical(p Protocol) (Protocol, error) { return Parse(string(p)) }
