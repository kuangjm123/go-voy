// Package codec bridges downstream and upstream AI wire protocols
// (OpenAI Chat Completions, OpenAI Responses, Anthropic Messages) on top of
// github.com/kuangjm123/aiconv while isolating aiconv types from core routing.
package codec

import (
	nethttp "net/http"
	"strings"
)

// Protocol identifies a normalized AI HTTP wire protocol matching aigwv1.ApiStyle.
type Protocol string

const (
	ProtocolOpenAIChat        Protocol = "API_STYLE_OPENAI_CHAT_COMPLETIONS"
	ProtocolOpenAIResponses   Protocol = "API_STYLE_OPENAI_RESPONSES"
	ProtocolAnthropicMessages Protocol = "API_STYLE_ANTHROPIC_MESSAGES"
)

const (
	// DefaultAnthropicVersion is injected when forwarding to Anthropic upstream
	// if the downstream caller did not provide an anthropic-version header.
	DefaultAnthropicVersion = "2023-06-01"
)

// RequestMeta holds protocol-agnostic fields extracted from an AI request body.
type RequestMeta struct {
	Model  string
	Stream bool
}

// TokenCounts holds canonical integer token counts extracted from a reply.
type TokenCounts struct {
	PromptTokens     int64
	CompletionTokens int64
	TotalTokens      int64
	Found            bool
}

// ParseProtocol normalizes an API style string (proto enum string or short alias)
// into a supported Protocol. Unspecified or unknown values default to
// ProtocolOpenAIChat to preserve M2-M5 compatibility.
func ParseProtocol(apiStyle string) Protocol {
	switch strings.ToUpper(strings.TrimSpace(apiStyle)) {
	case string(ProtocolAnthropicMessages), "ANTHROPIC", "ANTHROPIC_MESSAGES":
		return ProtocolAnthropicMessages
	case string(ProtocolOpenAIResponses), "OPENAI_RESPONSES", "RESPONSES":
		return ProtocolOpenAIResponses
	default:
		return ProtocolOpenAIChat
	}
}

// DefaultPath returns the canonical upstream path for p when no explicit
// prefix_rewrite overrides it.
func DefaultPath(p Protocol) string {
	switch p {
	case ProtocolAnthropicMessages:
		return "/v1/messages"
	case ProtocolOpenAIResponses:
		return "/v1/responses"
	default:
		return "/v1/chat/completions"
	}
}

// DetectDownstreamProtocol infers the client's wire protocol from the request path
// and headers.
func DetectDownstreamProtocol(rawPath string, headerLookup func(string) string) Protocol {
	path := rawPath
	if idx := strings.IndexByte(path, '?'); idx >= 0 {
		path = path[:idx]
	}
	path = strings.TrimSuffix(strings.ToLower(path), "/")
	switch {
	case strings.HasSuffix(path, "/messages"):
		return ProtocolAnthropicMessages
	case strings.HasSuffix(path, "/responses"):
		return ProtocolOpenAIResponses
	case strings.HasSuffix(path, "/chat/completions"), strings.HasSuffix(path, "/completions"):
		return ProtocolOpenAIChat
	}
	if headerLookup != nil {
		if headerLookup("Anthropic-Version") != "" {
			return ProtocolAnthropicMessages
		}
		if headerLookup("X-Api-Key") != "" && headerLookup("Authorization") == "" {
			return ProtocolAnthropicMessages
		}
	}
	return ProtocolOpenAIChat
}

// ApplyUpstreamAuth strips any client auth headers and injects the upstream
// provider credential header according to target API style and provider kind.
func ApplyUpstreamAuth(style Protocol, provider, apiKey string, headers nethttp.Header) {
	if headers == nil {
		return
	}
	headers.Del("Authorization")
	headers.Del("Proxy-Authorization")
	headers.Del("X-Api-Key")
	headers.Del("Api-Key")

	provLower := strings.ToLower(strings.TrimSpace(provider))
	switch {
	case strings.Contains(provLower, "azure"):
		headers.Set("Api-Key", apiKey)
	case style == ProtocolAnthropicMessages || provLower == "anthropic":
		headers.Set("X-Api-Key", apiKey)
		if headers.Get("Anthropic-Version") == "" {
			headers.Set("Anthropic-Version", DefaultAnthropicVersion)
		}
	default:
		headers.Set("Authorization", "Bearer "+apiKey)
	}
}
