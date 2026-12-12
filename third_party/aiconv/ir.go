package aiconv

import (
	"encoding/json"
	"strings"
)

// Kind is what a part of a message holds.
type Kind string

const (
	Text       Kind = "text"
	Image      Kind = "image"
	File       Kind = "file"
	ToolCall   Kind = "tool_call"
	ToolResult Kind = "tool_result"
	Thinking   Kind = "thinking"
	Search     Kind = "search"
)

// Hit is a page a web search already ran.
type Hit struct {
	Title   string
	URL     string
	Cited   string
	PageAge string
}

// Part is one block of a message.
type Part struct {
	Kind Kind
	Text string

	// Image or file.
	MediaType string
	Data      string // base64, without a data: prefix
	URL       string
	Detail    string // low, high, auto, or Responses' original

	// Tool call.
	ID   string
	Name string
	Args json.RawMessage // a JSON object

	// Tool result.
	CallID  string
	IsError bool
	Images  []Part

	// Thinking. Signature is Gemini's thoughtSignature or Anthropic's
	// thinking signature. SignedBy records which protocol wrote it
	// ("anthropic" or "gemini"); an encoder only writes a signature from its
	// own protocol back out. Sealed is reasoning the source API sealed; only
	// that API's encoder writes it back, byte for byte. SealedBy is
	// "anthropic" or "responses".
	Signature string
	SignedBy  string
	Sealed    json.RawMessage
	SealedBy  string

	// Loads names tools a Responses result asks to load. Responses writes it
	// back; other protocols drop it.
	Loads []string

	// Search. Text is the query.
	Hits []Hit
}

// Instruction is a system or developer text. It is not a conversation turn.
type Instruction struct {
	Role string // system or developer
	Text string
}

// Message is one user or assistant turn. Tool results are parts on a user message.
type Message struct {
	Role  string
	Parts []Part
}

// Tool is a function the model may call.
type Tool struct {
	Name        string
	Description string
	Schema      json.RawMessage
	Strict      bool
	// StrictSaid is true when the source protocol explicitly wrote a strict
	// field. Chat only writes strict when this is set; Responses always writes
	// it; Anthropic and Gemini ignore it.
	StrictSaid bool
	// Deferred marks a tool whose schema is loaded later. Only Responses and
	// Anthropic read it; this package does not rebuild the loading lifecycle.
	Deferred bool
}

// Reasoning is how hard the model was asked to think, and whether the
// thinking text should come back.
type Reasoning struct {
	On     bool
	Off    bool
	Effort string // none, minimal, low, medium, high, xhigh, max
	Budget *int
}

// Format is the shape asked for the answer. Nil means plain text.
type Format struct {
	Type   string // json_object or json_schema
	Name   string
	Schema json.RawMessage
	Strict bool
}

// Native holds pieces only one protocol writes back.
// Other encoders ignore the bag that is not theirs.
type Native struct {
	Responses ResponsesNative
	Anthropic AnthropicNative
	Gemini    GeminiNative
	Ollama    OllamaNative
}

// ResponsesToolMeta remembers the Responses shape of a tool that was flattened
// into a plain IR function.
type ResponsesToolMeta struct {
	// Kind is function, custom, namespace, or tool_search.
	Kind string
	// Namespace is set when the tool came from a namespace tool. Its IR name is
	// Namespace + "__" + InnerName.
	Namespace string
	InnerName string
	Format    json.RawMessage
	Execution string
}

// ResponsesNative is replayed only when the target is Responses.
type ResponsesNative struct {
	Include        []string
	ClientMetadata json.RawMessage
	// Text is the text object without its format, which lives on Turn.Format.
	Text json.RawMessage
	// AccessPrograms is Responses-only and written back unchanged.
	AccessPrograms json.RawMessage
	// WebAccess is web_search.external_web_access, written back only to
	// Responses.
	WebAccess json.RawMessage
	// Tools maps an IR tool name (namespace tools use the flattened name) to
	// the Responses shape needed to rebuild it.
	Tools map[string]ResponsesToolMeta
	// ToolOrder keeps the declaration order behind Tools.
	ToolOrder []string
}

// AnthropicNative is replayed only when the target is Anthropic.
type AnthropicNative struct {
	Metadata   json.RawMessage
	Safeguards json.RawMessage
}

// GeminiNative is replayed only when the target is Gemini.
type GeminiNative struct {
	ImageConfig json.RawMessage
	// GenConfig holds generationConfig keys this package does not map itself.
	GenConfig map[string]json.RawMessage
	// Tools are Gemini tool objects other than googleSearch, such as urlContext.
	Tools []json.RawMessage
}

// OllamaNative is replayed only when the target is Ollama.
// Options are runner settings such as num_ctx, not the sampling fields on Turn.
type OllamaNative struct {
	Options map[string]json.RawMessage
}

// Turn is one request, whichever protocol it arrived in.
type Turn struct {
	Model            string
	Stream           bool
	Instructions     []Instruction
	Messages         []Message
	Tools            []Tool
	ToolChoice       string // "", auto, none, required, or name:<tool>
	Parallel         *bool
	MaxTokens        int
	Temperature      *float64
	TopP             *float64
	TopK             *int
	Stop             []string
	Seed             *int
	FrequencyPenalty *float64
	PresencePenalty  *float64
	Reasoning        Reasoning
	Format           *Format
	WebSearch        bool
	ServiceTier      string
	CacheKey         string
	Native           Native
}

// Usage counts tokens with the cache split out of the prompt.
// Input does not include CacheRead or CacheWrite.
// OpenAI's and Gemini's prompt totals are Input + CacheRead + CacheWrite.
// Output includes Reasoning.
type Usage struct {
	Input        int
	Output       int
	CacheRead    int
	CacheWrite   int
	CacheWrite1h int
	Reasoning    int
}

// Prompt is the prompt total OpenAI and Gemini report.
func (u Usage) Prompt() int { return u.Input + u.CacheRead + u.CacheWrite }

func (u *Usage) merge(v Usage) {
	if v.Input > 0 {
		u.Input = v.Input
	}
	if v.Output > 0 {
		u.Output = v.Output
	}
	if v.CacheRead > 0 {
		u.CacheRead = v.CacheRead
	}
	if v.CacheWrite > 0 {
		u.CacheWrite = v.CacheWrite
	}
	if v.CacheWrite1h > 0 {
		u.CacheWrite1h = v.CacheWrite1h
	}
	if v.Reasoning > 0 {
		u.Reasoning = v.Reasoning
	}
}

// Reply is one assistant answer.
type Reply struct {
	ID    string
	Model string
	Parts []Part
	// Stop is stop, length, tool, or filter.
	Stop  string
	Usage Usage
	// SafeguardResults and StopDetails are Anthropic-only. Only the Anthropic
	// encoder writes them back.
	SafeguardResults json.RawMessage
	StopDetails      json.RawMessage
}

func (r Reasoning) active() bool {
	if r.Off {
		return false
	}
	return r.On || (r.Effort != "" && r.Effort != "none") || r.Budget != nil
}

func joinSplitCalls(ms []Message) []Message {
	out := make([]Message, 0, len(ms))
	for _, m := range ms {
		if n := len(out); n > 0 && m.Role == "assistant" && out[n-1].Role == "assistant" && hasCalls(out[n-1].Parts) {
			out[n-1].Parts = append(cloneParts(out[n-1].Parts), cloneParts(m.Parts)...)
			continue
		}
		out = append(out, Message{Role: m.Role, Parts: cloneParts(m.Parts)})
	}
	return out
}

// normalizeMessages drops empty assistant turns and merges adjacent messages
// with the same role. Tool results stay on their user message; each encoder
// places them where its protocol requires.
func normalizeMessages(ms []Message) []Message {
	out := make([]Message, 0, len(ms))
	for _, m := range ms {
		role := m.Role
		if role != "assistant" {
			role = "user"
		}
		parts := make([]Part, 0, len(m.Parts))
		for _, p := range m.Parts {
			if p.Kind == Text && p.Text == "" && p.Signature == "" {
				continue
			}
			parts = append(parts, p)
		}
		if role == "assistant" && emptyParts(parts) {
			continue
		}
		if len(parts) == 0 {
			continue
		}
		if n := len(out); n > 0 && out[n-1].Role == role {
			out[n-1].Parts = append(out[n-1].Parts, parts...)
			continue
		}
		out = append(out, Message{Role: role, Parts: parts})
	}
	return out
}

// emptyParts reports whether an assistant message carries no real content.
// An empty text part alone does not count.
func emptyParts(parts []Part) bool {
	for _, p := range parts {
		switch p.Kind {
		case Text:
			if strings.TrimSpace(p.Text) != "" || p.Signature != "" {
				return false
			}
		case Thinking:
			if p.Text != "" || p.Signature != "" || len(p.Sealed) > 0 {
				return false
			}
		case Search:
			if p.Text != "" || len(p.Hits) > 0 {
				return false
			}
		case Image, File:
			if p.Data != "" || p.URL != "" {
				return false
			}
		case ToolCall:
			return false
		case ToolResult:
			if strings.TrimSpace(p.Text) != "" || len(p.Images) > 0 {
				return false
			}
		}
	}
	return true
}

const (
	syntheticToolResult = "[no result was returned for this tool call]"
	orphanToolResult    = "[orphan tool result] "
)

type pairedCall struct {
	id       string
	name     string
	msg      int
	answered bool
}

// pairToolCalls repairs tool call/result pairing before encoding. Calls with no
// result get a synthetic result on the next user message, results with no call
// become text, and repeated results keep only the first.
func pairToolCalls(ms []Message) []Message {
	var calls []*pairedCall
	byID := map[string]*pairedCall{}
	for i := range ms {
		var kept []Part
		for _, p := range ms[i].Parts {
			switch p.Kind {
			case ToolCall:
				if p.ID != "" {
					c := &pairedCall{id: p.ID, name: p.Name, msg: i}
					byID[p.ID] = c
					calls = append(calls, c)
				}
				kept = append(kept, p)
			case ToolResult:
				if p.CallID != "" {
					if c, ok := byID[p.CallID]; ok && !c.answered {
						c.answered = true
						if p.Name == "" {
							p.Name = c.name
						}
						kept = append(kept, p)
						continue
					}
					if c, ok := byID[p.CallID]; ok && c.answered {
						// A repeated result for the same call is noise.
						continue
					}
				}
				text := p.Text
				if strings.TrimSpace(text) == "" {
					text = "(no text)"
				}
				kept = append(kept, Part{Kind: Text, Text: orphanToolResult + text})
				kept = append(kept, p.Images...)
			default:
				kept = append(kept, p)
			}
		}
		ms[i].Parts = kept
	}
	for _, c := range calls {
		if c.answered {
			continue
		}
		target := -1
		for j := c.msg + 1; j < len(ms); j++ {
			if ms[j].Role == "user" {
				target = j
				break
			}
		}
		if target < 0 {
			ms = append(ms, Message{Role: "user"})
			target = len(ms) - 1
		}
		ms[target].Parts = append(ms[target].Parts, Part{
			Kind: ToolResult, CallID: c.id, Name: c.name, Text: syntheticToolResult,
		})
	}
	return ms
}

func cloneParts(parts []Part) []Part {
	if len(parts) == 0 {
		return nil
	}
	return append([]Part(nil), parts...)
}

func hasCalls(parts []Part) bool {
	for _, p := range parts {
		if p.Kind == ToolCall {
			return true
		}
	}
	return false
}

func parseArgs(s string) json.RawMessage {
	s = strings.TrimSpace(s)
	if s == "" || s == "null" {
		return json.RawMessage(`{}`)
	}
	var inner string
	if json.Unmarshal([]byte(s), &inner) == nil {
		s = strings.TrimSpace(inner)
		if s == "" {
			return json.RawMessage(`{}`)
		}
	}
	if json.Valid([]byte(s)) && strings.HasPrefix(s, "{") {
		return json.RawMessage(s)
	}
	b, _ := json.Marshal(map[string]string{"input": s})
	return b
}

func argsObject(raw json.RawMessage) json.RawMessage {
	raw = bytesTrim(raw)
	if len(raw) == 0 || string(raw) == "null" {
		return json.RawMessage(`{}`)
	}
	if raw[0] == '{' {
		return raw
	}
	return parseArgs(string(raw))
}

func argsString(raw json.RawMessage) string {
	raw = argsObject(raw)
	return string(raw)
}

func normEffort(s string) string {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "none", "minimal", "low", "medium", "high", "xhigh", "max":
		return strings.ToLower(strings.TrimSpace(s))
	default:
		return ""
	}
}

// joinBlockText joins text parts with a blank line. Unlike joinTextParts it is
// only for system/instruction text, where block boundaries matter.
func joinBlockText(parts []Part) string {
	var b strings.Builder
	for _, p := range parts {
		if p.Kind != Text || strings.TrimSpace(p.Text) == "" {
			continue
		}
		if b.Len() > 0 {
			b.WriteString("\n\n")
		}
		b.WriteString(p.Text)
	}
	return b.String()
}

func instructionText(ins []Instruction) string {
	var b strings.Builder
	for _, in := range ins {
		if strings.TrimSpace(in.Text) == "" {
			continue
		}
		if b.Len() > 0 {
			b.WriteString("\n\n")
		}
		b.WriteString(in.Text)
	}
	return b.String()
}

func searchText(p Part) string {
	var b strings.Builder
	b.WriteString("[web search: ")
	b.WriteString(p.Text)
	b.WriteString("]")
	for _, h := range p.Hits {
		b.WriteByte('\n')
		b.WriteString("- ")
		if h.Title != "" {
			b.WriteString(h.Title)
		}
		if h.URL != "" {
			if h.Title != "" {
				b.WriteByte(' ')
			}
			b.WriteByte('(')
			b.WriteString(h.URL)
			b.WriteByte(')')
		}
		if h.Cited != "" {
			b.WriteString("\n  ")
			b.WriteString(h.Cited)
		}
	}
	return b.String()
}

func attachmentText(p Part) string {
	mt := p.MediaType
	if mt == "" {
		mt = "file"
	}
	if p.URL != "" {
		return "[attachment " + mt + ": " + p.URL + "]"
	}
	return "[attachment " + mt + "]"
}

// prepareTurn copies messages so encoding does not alias the caller, then
// normalizes roles and repairs tool call/result pairing. Same-protocol request
// passthrough never reaches here.
func prepareTurn(t Turn, opt *Options) Turn {
	if opt != nil && opt.Model != "" {
		t.Model = opt.Model
	}
	t.Messages = joinSplitCalls(t.Messages)
	fillCallIDs(t.Messages)
	t.Messages = normalizeMessages(t.Messages)
	t.Messages = pairToolCalls(t.Messages)
	return t
}

func prepareReply(r Reply, opt *Options) Reply {
	if opt != nil && opt.Model != "" {
		r.Model = opt.Model
	}
	r.Stop = withToolStop(r.Stop, r.Parts)
	if r.Stop == "" {
		r.Stop = "stop"
	}
	return r
}
