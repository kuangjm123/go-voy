// Package guardrails implements a pluggable AI safety & DLP filter chain for
// go-voy: reversible PII redaction/restoration (including streaming SSE chunks),
// prompt-injection/regex blocking, and external ext_proc-style HTTP callouts
// with explicit fail-open / fail-closed semantics.
package guardrails

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	nethttp "net/http"
	"regexp"
	"strings"
	"time"
)

// Action indicates how the AI filter should handle a prompt or response.
type Action string

const (
	ActionAllow  Action = "ALLOW"
	ActionModify Action = "MODIFY"
	ActionBlock  Action = "BLOCK"
)

// Result is returned by a Guardrail inspection.
type Result struct {
	Action Action
	Body   []byte
	Reason string
	Rule   string
}

// RequestState holds per-request guardrail state (e.g. reversible PII map and
// partial cross-chunk placeholder buffer during SSE streaming).
type RequestState struct {
	TeamID           string
	Model            string
	VirtualKeyID     string
	PlaceholderToRaw map[string]string
	RawToPlaceholder map[string]string
	NextSeq          int
	StreamPending    string
}

// NewRequestState creates an initialized per-request state.
func NewRequestState(teamID, model, vkID string) *RequestState {
	return &RequestState{
		TeamID:           teamID,
		Model:            model,
		VirtualKeyID:     vkID,
		PlaceholderToRaw: make(map[string]string),
		RawToPlaceholder: make(map[string]string),
	}
}

// Guardrail inspects or transforms prompts, non-streaming responses, and SSE chunks.
type Guardrail interface {
	Name() string
	CheckPrompt(ctx context.Context, body []byte, state *RequestState) (Result, error)
	CheckResponse(ctx context.Context, body []byte, state *RequestState) (Result, error)
	CheckStreamChunk(ctx context.Context, chunk []byte, endStream bool, state *RequestState) (Result, error)
}

// Chain executes an ordered pipeline of Guardrails.
type Chain struct {
	guards []Guardrail
}

// NewChain constructs a Guardrail chain.
func NewChain(guards ...Guardrail) *Chain {
	out := make([]Guardrail, 0, len(guards))
	for _, g := range guards {
		if g != nil {
			out = append(out, g)
		}
	}
	return &Chain{guards: out}
}

// Empty reports whether no guardrails are configured.
func (c *Chain) Empty() bool { return c == nil || len(c.guards) == 0 }

// CheckPrompt runs every guardrail in forward order on the outgoing prompt body.
func (c *Chain) CheckPrompt(ctx context.Context, body []byte, state *RequestState) (Result, error) {
	if c.Empty() {
		return Result{Action: ActionAllow, Body: body}, nil
	}
	cur := body
	modified := false
	for _, g := range c.guards {
		res, err := g.CheckPrompt(ctx, cur, state)
		if err != nil {
			return Result{}, err
		}
		if res.Action == ActionBlock {
			if res.Rule == "" {
				res.Rule = g.Name()
			}
			return res, nil
		}
		if res.Action == ActionModify && len(res.Body) > 0 {
			cur = res.Body
			modified = true
		}
	}
	act := ActionAllow
	if modified {
		act = ActionModify
	}
	return Result{Action: act, Body: cur}, nil
}

// CheckResponse runs every guardrail in reverse order on a non-streaming response.
func (c *Chain) CheckResponse(ctx context.Context, body []byte, state *RequestState) (Result, error) {
	if c.Empty() {
		return Result{Action: ActionAllow, Body: body}, nil
	}
	cur := body
	modified := false
	for i := len(c.guards) - 1; i >= 0; i-- {
		g := c.guards[i]
		res, err := g.CheckResponse(ctx, cur, state)
		if err != nil {
			return Result{}, err
		}
		if res.Action == ActionBlock {
			if res.Rule == "" {
				res.Rule = g.Name()
			}
			return res, nil
		}
		if res.Action == ActionModify && len(res.Body) > 0 {
			cur = res.Body
			modified = true
		}
	}
	act := ActionAllow
	if modified {
		act = ActionModify
	}
	return Result{Action: act, Body: cur}, nil
}

// CheckStreamChunk runs every guardrail in reverse order on one SSE chunk.
func (c *Chain) CheckStreamChunk(ctx context.Context, chunk []byte, endStream bool, state *RequestState) (Result, error) {
	if c.Empty() {
		return Result{Action: ActionAllow, Body: chunk}, nil
	}
	cur := chunk
	modified := false
	for i := len(c.guards) - 1; i >= 0; i-- {
		g := c.guards[i]
		res, err := g.CheckStreamChunk(ctx, cur, endStream, state)
		if err != nil {
			return Result{}, err
		}
		if res.Action == ActionBlock {
			if res.Rule == "" {
				res.Rule = g.Name()
			}
			return res, nil
		}
		if res.Action == ActionModify {
			cur = res.Body
			modified = true
		}
	}
	act := ActionAllow
	if modified {
		act = ActionModify
	}
	return Result{Action: act, Body: cur}, nil
}

// ---------------------------------------------------------------------------
// 1. Reversible PII Redaction / Restoration Guard (DLP)
// ---------------------------------------------------------------------------

type piiPattern struct {
	label string
	re    *regexp.Regexp
}

var defaultPIIPatterns = []piiPattern{
	{label: "EMAIL", re: regexp.MustCompile(`[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}`)},
	{label: "PHONE", re: regexp.MustCompile(`\b1[3-9]\d{9}\b`)},
	{label: "IDCARD", re: regexp.MustCompile(`\b[1-9]\d{5}(19|20)\d{2}(0[1-9]|1[0-2])(0[1-9]|[12]\d|3[01])\d{3}[\dXx]\b`)},
	{label: "APIKEY", re: regexp.MustCompile(`\b(?:sk-[a-zA-Z0-9_\-]{16,}|AKIA[0-9A-Z]{16})\b`)},
}

// PIIGuard detects sensitive PII/secrets in prompts, replaces them with
// deterministic placeholders (<PII_PHONE_1>, <PII_EMAIL_1>, ...), and can
// optionally restore them in responses and streaming SSE chunks.
type PIIGuard struct {
	RestoreOnResponse bool
	patterns          []piiPattern
}

// NewPIIGuard builds a PIIGuard with standard DLP patterns.
func NewPIIGuard(restoreOnResponse bool) *PIIGuard {
	return &PIIGuard{
		RestoreOnResponse: restoreOnResponse,
		patterns:          defaultPIIPatterns,
	}
}

func (g *PIIGuard) Name() string { return "pii_guard" }

func (g *PIIGuard) CheckPrompt(_ context.Context, body []byte, state *RequestState) (Result, error) {
	if state == nil || len(body) == 0 {
		return Result{Action: ActionAllow, Body: body}, nil
	}
	var obj map[string]any
	if err := json.Unmarshal(body, &obj); err != nil {
		return Result{Action: ActionAllow, Body: body}, nil
	}
	changed := false
	redactString := func(s string) string {
		out := s
		for _, pat := range g.patterns {
			out = pat.re.ReplaceAllStringFunc(out, func(match string) string {
				if ph, exists := state.RawToPlaceholder[match]; exists {
					changed = true
					return ph
				}
				state.NextSeq++
				ph := fmt.Sprintf("<PII_%s_%d>", pat.label, state.NextSeq)
				state.RawToPlaceholder[match] = ph
				state.PlaceholderToRaw[ph] = match
				changed = true
				return ph
			})
		}
		return out
	}

	// Only inspect user/system prompt content fields, never top-level model/route keys.
	var walk func(v any) any
	walk = func(v any) any {
		switch x := v.(type) {
		case string:
			return redactString(x)
		case []any:
			for i, elem := range x {
				x[i] = walk(elem)
			}
			return x
		case map[string]any:
			for k, val := range x {
				if k == "content" || k == "text" || k == "input" || k == "system" || k == "instructions" || k == "prompt" {
					x[k] = walk(val)
				} else if k == "messages" || k == "parts" {
					x[k] = walk(val)
				}
			}
			return x
		default:
			return v
		}
	}
	for _, key := range []string{"messages", "input", "system", "instructions", "contents", "prompt"} {
		if v, ok := obj[key]; ok {
			obj[key] = walk(v)
		}
	}
	if !changed {
		return Result{Action: ActionAllow, Body: body}, nil
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(obj); err != nil {
		return Result{Action: ActionAllow, Body: body}, nil
	}
	return Result{Action: ActionModify, Body: bytes.TrimSpace(buf.Bytes()), Reason: "pii_redacted"}, nil
}

func (g *PIIGuard) CheckResponse(_ context.Context, body []byte, state *RequestState) (Result, error) {
	if !g.RestoreOnResponse || state == nil || len(state.PlaceholderToRaw) == 0 {
		return Result{Action: ActionAllow, Body: body}, nil
	}
	s := string(body)
	replaced := s
	for ph, raw := range state.PlaceholderToRaw {
		replaced = strings.ReplaceAll(replaced, ph, raw)
	}
	if replaced == s {
		return Result{Action: ActionAllow, Body: body}, nil
	}
	return Result{Action: ActionModify, Body: []byte(replaced)}, nil
}

func (g *PIIGuard) CheckStreamChunk(_ context.Context, chunk []byte, endStream bool, state *RequestState) (Result, error) {
	if !g.RestoreOnResponse || state == nil || len(state.PlaceholderToRaw) == 0 {
		return Result{Action: ActionAllow, Body: chunk}, nil
	}
	combined := state.StreamPending + string(chunk)
	state.StreamPending = ""

	for ph, raw := range state.PlaceholderToRaw {
		combined = strings.ReplaceAll(combined, ph, raw)
	}

	// If not endStream, hold back a trailing partial "<PII_..." prefix only when
	// it sits directly at the end of the chunk without crossing JSON/SSE delimiters.
	if !endStream {
		if idx := strings.LastIndex(combined, "<PII_"); idx >= 0 && len(combined)-idx < 32 &&
			!strings.ContainsAny(combined[idx:], ">\"}\r\n") {
			state.StreamPending = combined[idx:]
			combined = combined[:idx]
		} else if strings.HasSuffix(combined, "<") || strings.HasSuffix(combined, "<P") || strings.HasSuffix(combined, "<PI") || strings.HasSuffix(combined, "<PII") {
			cut := strings.LastIndexByte(combined, '<')
			state.StreamPending = combined[cut:]
			combined = combined[:cut]
		}
	}
	return Result{Action: ActionModify, Body: []byte(combined)}, nil
}

// ---------------------------------------------------------------------------
// 2. Prompt Injection & Content Safety Regex Guard
// ---------------------------------------------------------------------------

var defaultPromptInjectionPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)ignore\s+(all\s+)?(previous|prior|above)\s+instructions`),
	regexp.MustCompile(`(?i)reveal\s+(your\s+)?(system\s+prompt|hidden\s+instructions)`),
	regexp.MustCompile(`(?i)disregard\s+all\s+safety\s+(rules|guidelines)`),
}

// ContentGuard blocks prompts or responses matching prompt-injection or custom
// policy regex patterns.
type ContentGuard struct {
	BlockPromptInjection bool
	DeniedRegexes        []*regexp.Regexp
}

// NewContentGuard compiles custom denied regexes and optionally enables
// built-in prompt injection heuristics.
func NewContentGuard(blockPromptInjection bool, patterns []string) (*ContentGuard, error) {
	compiled := make([]*regexp.Regexp, 0, len(patterns))
	for _, p := range patterns {
		re, err := regexp.Compile(p)
		if err != nil {
			return nil, fmt.Errorf("guardrails: compile regex %q: %w", p, err)
		}
		compiled = append(compiled, re)
	}
	return &ContentGuard{
		BlockPromptInjection: blockPromptInjection,
		DeniedRegexes:        compiled,
	}, nil
}

func (g *ContentGuard) Name() string { return "content_guard" }

func (g *ContentGuard) CheckPrompt(_ context.Context, body []byte, _ *RequestState) (Result, error) {
	if g.BlockPromptInjection {
		for _, re := range defaultPromptInjectionPatterns {
			if re.Match(body) {
				return Result{Action: ActionBlock, Reason: "prompt injection detected", Rule: "prompt_injection"}, nil
			}
		}
	}
	for _, re := range g.DeniedRegexes {
		if re.Match(body) {
			return Result{Action: ActionBlock, Reason: "content blocked by safety policy", Rule: "denied_pattern"}, nil
		}
	}
	return Result{Action: ActionAllow, Body: body}, nil
}

func (g *ContentGuard) CheckResponse(_ context.Context, body []byte, _ *RequestState) (Result, error) {
	for _, re := range g.DeniedRegexes {
		if re.Match(body) {
			return Result{Action: ActionBlock, Reason: "response blocked by safety policy", Rule: "denied_pattern"}, nil
		}
	}
	return Result{Action: ActionAllow, Body: body}, nil
}

func (g *ContentGuard) CheckStreamChunk(_ context.Context, chunk []byte, _ bool, _ *RequestState) (Result, error) {
	for _, re := range g.DeniedRegexes {
		if re.Match(chunk) {
			return Result{Action: ActionBlock, Reason: "stream chunk blocked by safety policy", Rule: "denied_pattern"}, nil
		}
	}
	return Result{Action: ActionAllow, Body: chunk}, nil
}

// ---------------------------------------------------------------------------
// 3. External Guardrail / ext_proc-style HTTP Webhook Callout
// ---------------------------------------------------------------------------

// ExtProcHTTPGuard delegates prompt/response inspection to an external safety
// microservice (e.g. Llama Guard, ShieldGemma, Presidio, enterprise DLP) with
// strict timeout and explicit fail-open / fail-closed semantics.
type ExtProcHTTPGuard struct {
	EndpointURL string
	APIKey      string
	Timeout     time.Duration
	FailOpen    bool
	HTTPClient  *nethttp.Client
}

func (g *ExtProcHTTPGuard) Name() string { return "ext_proc_http" }

func (g *ExtProcHTTPGuard) call(ctx context.Context, phase string, body []byte, state *RequestState) (Result, error) {
	timeout := g.Timeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var teamID, model string
	if state != nil {
		teamID = state.TeamID
		model = state.Model
	}
	payload, _ := json.Marshal(map[string]any{
		"phase":   phase,
		"team_id": teamID,
		"model":   model,
		"body":    string(body),
	})
	req, err := nethttp.NewRequestWithContext(reqCtx, nethttp.MethodPost, g.EndpointURL, bytes.NewReader(payload))
	if err != nil {
		return g.onErr(body, err)
	}
	req.Header.Set("Content-Type", "application/json")
	if g.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+g.APIKey)
	}
	hc := g.HTTPClient
	if hc == nil {
		hc = &nethttp.Client{Timeout: timeout}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return g.onErr(body, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return g.onErr(body, fmt.Errorf("ext_proc status %d", resp.StatusCode))
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return g.onErr(body, err)
	}
	var decision struct {
		Action       Action `json:"action"`
		ModifiedBody string `json:"modified_body"`
		Reason       string `json:"reason"`
		Rule         string `json:"rule"`
	}
	if err := json.Unmarshal(raw, &decision); err != nil {
		return g.onErr(body, err)
	}
	switch decision.Action {
	case ActionAllow:
		return Result{Action: ActionAllow, Body: body}, nil
	case ActionBlock:
		return Result{Action: ActionBlock, Reason: decision.Reason, Rule: decision.Rule}, nil
	case ActionModify:
		return Result{Action: ActionModify, Body: []byte(decision.ModifiedBody), Reason: decision.Reason}, nil
	default:
		return g.onErr(body, fmt.Errorf("ext_proc returned unknown action %q", decision.Action))
	}
}

func (g *ExtProcHTTPGuard) onErr(body []byte, err error) (Result, error) {
	if g.FailOpen {
		return Result{Action: ActionAllow, Body: body}, nil
	}
	return Result{Action: ActionBlock, Reason: "external guardrail unavailable: " + err.Error(), Rule: "ext_proc_error"}, nil
}

func (g *ExtProcHTTPGuard) CheckPrompt(ctx context.Context, body []byte, state *RequestState) (Result, error) {
	return g.call(ctx, "prompt", body, state)
}

func (g *ExtProcHTTPGuard) CheckResponse(ctx context.Context, body []byte, state *RequestState) (Result, error) {
	return g.call(ctx, "response", body, state)
}

func (g *ExtProcHTTPGuard) CheckStreamChunk(_ context.Context, chunk []byte, _ bool, _ *RequestState) (Result, error) {
	return Result{Action: ActionAllow, Body: chunk}, nil
}
