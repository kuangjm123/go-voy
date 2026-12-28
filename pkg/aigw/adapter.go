package aigw

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	nethttp "net/http"
	"net/url"
	"strconv"
	"strings"

	"go-voy/pkg/aigw/codec"
	voyhttp "go-voy/pkg/http"
)

const (
	maxJSONDepth   = 32
	maxModelLength = 128
)

// ChatRequestMeta holds the fields extracted from an AI request JSON body.
type ChatRequestMeta struct {
	Model  string
	Stream bool
}

// ParseChatCompletionsBody validates and extracts model and stream from an
// OpenAI-compatible JSON request body using default security bounds.
func ParseChatCompletionsBody(contentType string, body []byte) (ChatRequestMeta, error) {
	return ParseChatCompletionsBodyWithLimits(contentType, body, maxJSONDepth, maxModelLength)
}

// ParseChatCompletionsBodyWithLimits validates and extracts model and stream
// with explicit JSON nesting depth and model name length caps.
func ParseChatCompletionsBodyWithLimits(contentType string, body []byte, maxDepth, maxModelLen int) (ChatRequestMeta, error) {
	return ParseRequestBodyForProtocol(codec.ProtocolOpenAIChat, contentType, body, maxDepth, maxModelLen)
}

// ParseRequestBodyForProtocol validates and extracts model and stream across
// supported downstream wire protocols.
func ParseRequestBodyForProtocol(style codec.Protocol, contentType string, body []byte, maxDepth, maxModelLen int) (ChatRequestMeta, error) {
	meta, err := codec.ExtractRequestMeta(style, contentType, body, maxDepth, maxModelLen)
	if err != nil {
		return ChatRequestMeta{}, err
	}
	return ChatRequestMeta{Model: meta.Model, Stream: meta.Stream}, nil
}

// RewriteModelInJSON replaces only the top-level "model" field in a JSON object
// while preserving all other fields verbatim.
func RewriteModelInJSON(body []byte, upstreamModel string) ([]byte, error) {
	return codec.RewriteModelInJSON(body, upstreamModel)
}

// OpenAIErrorBody encodes an OpenAI-compatible JSON error payload.
func OpenAIErrorBody(message, errType, code string) []byte {
	payload := struct {
		Error struct {
			Message string `json:"message"`
			Type    string `json:"type"`
			Code    string `json:"code"`
		} `json:"error"`
	}{}
	payload.Error.Message = message
	payload.Error.Type = errType
	payload.Error.Code = code
	b, _ := json.Marshal(payload)
	return b
}

// RouteRewriteConfig carries the route-level HTTP rewrites needed when
// constructing an upstream attempt request.
type RouteRewriteConfig struct {
	MatchedPrefix          string
	PrefixRewrite          string
	HostRewrite            string
	RequestHeadersToAdd    map[string]string
	RequestHeadersToRemove []string
}

// BuildUpstreamAttemptRequest builds a fresh, isolated *http.Request for one
// AI attempt from the immutable downstream voyhttp.Request snapshot.
func BuildUpstreamAttemptRequest(
	req *voyhttp.Request,
	secrets SecretLookup,
	candidate AttemptCandidate,
	requestedModel string,
	rewrite RouteRewriteConfig,
	attempt int,
	idempotencyKey string,
	hostAuthority string,
) (*nethttp.Request, error) {
	u, err := url.ParseRequestURI(req.Path)
	if err != nil {
		return nil, err
	}
	if u.Path == "" {
		u.Path = "/"
	}
	fromStyle := codec.DetectDownstreamProtocol(u.Path, func(k string) string {
		if req.Headers == nil {
			return ""
		}
		return req.Headers.Get(k)
	})
	toStyle := codec.ParseProtocol(candidate.APIStyle)

	if rewrite.PrefixRewrite != "" && rewrite.MatchedPrefix != "" && strings.HasPrefix(u.Path, rewrite.MatchedPrefix) {
		u.Path = rewrite.PrefixRewrite + strings.TrimPrefix(u.Path, rewrite.MatchedPrefix)
	} else if fromStyle != toStyle {
		isStream := false
		if meta, mErr := codec.ExtractRequestMeta(fromStyle, "", req.Body, maxJSONDepth, maxModelLength); mErr == nil {
			isStream = meta.Stream
		}
		targetM := candidate.UpstreamModel
		if targetM == "" {
			targetM = requestedModel
		}
		u.Path = codec.DefaultPathForModel(toStyle, targetM, isStream)
		if toStyle == codec.ProtocolGemini && isStream {
			q := u.Query()
			q.Set("alt", "sse")
			u.RawQuery = q.Encode()
		}
	}

	baseU, err := url.Parse(candidate.BaseURL)
	if err != nil || baseU.Scheme != "https" || baseU.Host == "" {
		return nil, fmt.Errorf("invalid candidate base_url %q", candidate.BaseURL)
	}

	var credBytes []byte
	var ok bool
	if secrets != nil {
		credBytes, _, ok = secrets.GetGeneric(candidate.CredentialSecret)
	}
	if !ok || len(credBytes) == 0 {
		return nil, fmt.Errorf("credential secret %q unavailable", candidate.CredentialSecret)
	}
	apiKey := strings.TrimRight(string(credBytes), "\r\n")

	body := req.Body
	targetModel := ""
	if candidate.UpstreamModel != "" && candidate.UpstreamModel != requestedModel {
		targetModel = candidate.UpstreamModel
	} else if fromStyle != toStyle && candidate.UpstreamModel != "" {
		targetModel = candidate.UpstreamModel
	}
	if fromStyle != toStyle || targetModel != "" || toStyle == codec.ProtocolOpenAIChat {
		encoded, err := codec.EncodeUpstreamRequest(fromStyle, toStyle, body, targetModel)
		if err != nil {
			return nil, fmt.Errorf("encode upstream request (%s -> %s): %w", fromStyle, toStyle, err)
		}
		body = encoded
	}

	headers := voyhttp.CloneHeader(req.Headers)
	voyhttp.RemoveHopByHop(headers)
	headers.Del("Content-Length")
	headers.Del("Host")

	for k, v := range rewrite.RequestHeadersToAdd {
		headers.Set(k, v)
	}
	for _, k := range rewrite.RequestHeadersToRemove {
		headers.Del(k)
	}

	// Strip any downstream client credentials and inject provider-specific auth.
	codec.ApplyUpstreamAuth(toStyle, candidate.Provider, apiKey, headers)
	headers.Set("Accept-Encoding", "identity")
	if idempotencyKey != "" {
		headers.Set("Idempotency-Key", idempotencyKey)
	}

	clientIP := req.RemoteAddr
	if hostPart, _, err := net.SplitHostPort(clientIP); err == nil {
		clientIP = hostPart
	}
	if clientIP != "" {
		if prior := headers.Get("X-Forwarded-For"); prior != "" {
			headers.Set("X-Forwarded-For", prior+", "+clientIP)
		} else {
			headers.Set("X-Forwarded-For", clientIP)
		}
	}
	headers.Set("X-Forwarded-Proto", "https")
	if req.Host != "" {
		headers.Set("X-Forwarded-Host", req.Host)
	}
	headers.Set("X-Envoy-Attempt-Count", strconv.Itoa(attempt))

	hostHeader := baseU.Host
	if rewrite.HostRewrite != "" {
		hostHeader = rewrite.HostRewrite
	} else if hostHeader == "" {
		hostHeader = hostAuthority
	}

	outreq := &nethttp.Request{
		Method:        req.Method,
		URL:           &url.URL{Scheme: "https", Host: baseU.Host, Path: u.Path, RawPath: u.RawPath, RawQuery: u.RawQuery},
		Header:        headers,
		Host:          hostHeader,
		ContentLength: int64(len(body)),
		Close:         false,
		Body:          io.NopCloser(bytes.NewReader(body)),
	}
	return outreq, nil
}
