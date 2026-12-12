package aigw

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	nethttp "net/http"
	"net/url"
	"strconv"
	"strings"

	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/secret"
)

const (
	maxJSONDepth   = 32
	maxModelLength = 128
)

// ChatRequestMeta holds the fields extracted from an OpenAI chat completions JSON body.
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
	if maxDepth <= 0 {
		maxDepth = maxJSONDepth
	}
	if maxModelLen <= 0 {
		maxModelLen = maxModelLength
	}
	if contentType != "" {
		mediaType := strings.ToLower(strings.TrimSpace(strings.Split(contentType, ";")[0]))
		if mediaType != "application/json" {
			return ChatRequestMeta{}, fmt.Errorf("unsupported Content-Type %q: expected application/json", mediaType)
		}
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return ChatRequestMeta{}, errors.New("request body is empty")
	}
	if err := checkJSONDepth(body, maxDepth); err != nil {
		return ChatRequestMeta{}, err
	}

	var obj map[string]json.RawMessage
	if err := json.Unmarshal(body, &obj); err != nil {
		return ChatRequestMeta{}, fmt.Errorf("malformed JSON body: %w", err)
	}
	rawModel, ok := obj["model"]
	if !ok {
		return ChatRequestMeta{}, errors.New("missing required field \"model\"")
	}
	var model string
	if err := json.Unmarshal(rawModel, &model); err != nil {
		return ChatRequestMeta{}, errors.New("field \"model\" must be a string")
	}
	model = strings.TrimSpace(model)
	if model == "" {
		return ChatRequestMeta{}, errors.New("field \"model\" must be non-empty")
	}
	if len(model) > maxModelLen {
		return ChatRequestMeta{}, fmt.Errorf("field \"model\" exceeds %d bytes", maxModelLen)
	}

	var stream bool
	if rawStream, ok := obj["stream"]; ok && len(bytes.TrimSpace(rawStream)) > 0 && string(bytes.TrimSpace(rawStream)) != "null" {
		if err := json.Unmarshal(rawStream, &stream); err != nil {
			return ChatRequestMeta{}, errors.New("field \"stream\" must be a boolean")
		}
	}
	return ChatRequestMeta{Model: model, Stream: stream}, nil
}

func checkJSONDepth(data []byte, limit int) error {
	depth := 0
	inString := false
	escaped := false
	for _, b := range data {
		if inString {
			if escaped {
				escaped = false
				continue
			}
			if b == '\\' {
				escaped = true
				continue
			}
			if b == '"' {
				inString = false
			}
			continue
		}
		switch b {
		case '"':
			inString = true
		case '{', '[':
			depth++
			if depth > limit {
				return fmt.Errorf("JSON nesting depth exceeds %d", limit)
			}
		case '}', ']':
			if depth > 0 {
				depth--
			}
		}
	}
	return nil
}

// RewriteModelInJSON replaces only the top-level "model" field in a JSON object
// while preserving all other fields verbatim.
func RewriteModelInJSON(body []byte, upstreamModel string) ([]byte, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(body, &obj); err != nil {
		return nil, err
	}
	encodedModel, err := json.Marshal(upstreamModel)
	if err != nil {
		return nil, err
	}
	obj["model"] = json.RawMessage(encodedModel)
	return json.Marshal(obj)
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
	secrets *secret.Store,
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
	if rewrite.PrefixRewrite != "" && rewrite.MatchedPrefix != "" && strings.HasPrefix(u.Path, rewrite.MatchedPrefix) {
		u.Path = rewrite.PrefixRewrite + strings.TrimPrefix(u.Path, rewrite.MatchedPrefix)
	}

	baseU, err := url.Parse(candidate.BaseURL)
	if err != nil || baseU.Scheme != "https" || baseU.Host == "" {
		return nil, fmt.Errorf("invalid candidate base_url %q", candidate.BaseURL)
	}

	credBytes, _, ok := secrets.GetGeneric(candidate.CredentialSecret)
	if !ok || len(credBytes) == 0 {
		return nil, fmt.Errorf("credential secret %q unavailable", candidate.CredentialSecret)
	}
	apiKey := strings.TrimRight(string(credBytes), "\r\n")

	body := req.Body
	if candidate.UpstreamModel != "" && candidate.UpstreamModel != requestedModel {
		rewritten, err := RewriteModelInJSON(body, candidate.UpstreamModel)
		if err != nil {
			return nil, fmt.Errorf("rewrite model: %w", err)
		}
		body = rewritten
	}

	headers := voyhttp.CloneHeader(req.Headers)
	voyhttp.RemoveHopByHop(headers)
	headers.Del("Content-Length")
	headers.Del("Host")
	// Strip any downstream client credentials before injecting provider credentials.
	headers.Del("Authorization")
	headers.Del("Proxy-Authorization")
	headers.Del("X-Api-Key")
	headers.Del("Api-Key")

	for k, v := range rewrite.RequestHeadersToAdd {
		headers.Set(k, v)
	}
	for _, k := range rewrite.RequestHeadersToRemove {
		headers.Del(k)
	}

	headers.Set("Authorization", "Bearer "+apiKey)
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
