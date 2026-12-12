package aiconv

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

var ollamaKnown = map[string]bool{
	"temperature": true, "top_p": true, "top_k": true, "stop": true, "seed": true,
	"num_predict": true, "frequency_penalty": true, "presence_penalty": true,
}

func decodeOllamaTurn(body []byte) (Turn, error) {
	var o struct {
		Model    string                     `json:"model"`
		Messages []ollamaMsg                `json:"messages"`
		Prompt   string                     `json:"prompt"`
		System   string                     `json:"system"`
		Images   []string                   `json:"images"`
		Tools    []json.RawMessage          `json:"tools"`
		Format   json.RawMessage            `json:"format"`
		Options  map[string]json.RawMessage `json:"options"`
		Stream   *bool                      `json:"stream"`
		Think    json.RawMessage            `json:"think"`
	}
	if err := json.Unmarshal(body, &o); err != nil {
		return Turn{}, fmt.Errorf("aiconv: invalid ollama request: %w", err)
	}
	t := Turn{Model: o.Model, Stream: o.Stream == nil || *o.Stream}
	if err := t.readOllamaThink(o.Think); err != nil {
		return Turn{}, err
	}
	t.readOllamaOptions(o.Options)
	t.Format = ollamaFormat(o.Format)
	if len(o.Messages) == 0 {
		if strings.TrimSpace(o.Prompt) == "" && len(o.Images) == 0 && o.System == "" {
			return Turn{}, fmt.Errorf("aiconv: ollama request has nothing to say")
		}
		if o.System != "" {
			t.Instructions = []Instruction{{Role: "system", Text: o.System}}
		}
		t.Messages = []Message{{Role: "user", Parts: ollamaUserParts(o.Prompt, o.Images)}}
	} else {
		msgs, err := ollamaMessages(o.Messages)
		if err != nil {
			return Turn{}, err
		}
		t.Instructions = msgs.ins
		t.Messages = msgs.msgs
	}
	for _, raw := range o.Tools {
		_, _, fn, ok := chatToolOf(raw)
		if ok {
			t.Tools = append(t.Tools, fn)
		}
	}
	return t, nil
}

type ollamaMsg struct {
	Role       string       `json:"role"`
	Content    string       `json:"content"`
	Thinking   string       `json:"thinking"`
	Images     []string     `json:"images"`
	ToolCalls  []ollamaCall `json:"tool_calls"`
	ToolName   string       `json:"tool_name"`
	ToolCallID string       `json:"tool_call_id"`
}

type ollamaCall struct {
	ID       string `json:"id,omitempty"`
	Function struct {
		Index     int             `json:"index"`
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	} `json:"function"`
}

type ollamaDecoded struct {
	ins  []Instruction
	msgs []Message
}

func ollamaMessages(in []ollamaMsg) (ollamaDecoded, error) {
	var out ollamaDecoded
	type open struct{ id, name string }
	var pending []open
	var results []Part
	flush := func() {
		if len(results) == 0 {
			return
		}
		out.msgs = append(out.msgs, Message{Role: "user", Parts: results})
		results = nil
	}
	for i, m := range in {
		role := strings.ToLower(m.Role)
		switch role {
		case "system", "developer":
			flush()
			r := role
			if r != "developer" {
				r = "system"
			}
			out.ins = append(out.ins, Instruction{Role: r, Text: m.Content})
		case "user":
			flush()
			out.msgs = append(out.msgs, Message{Role: "user", Parts: ollamaUserParts(m.Content, m.Images)})
		case "assistant":
			flush()
			msg := Message{Role: "assistant"}
			if m.Thinking != "" {
				msg.Parts = append(msg.Parts, Part{Kind: Thinking, Text: m.Thinking})
			}
			if m.Content != "" {
				msg.Parts = append(msg.Parts, Part{Kind: Text, Text: m.Content})
			}
			pending = nil
			for j, tc := range m.ToolCalls {
				id := tc.ID
				if id == "" {
					id = fmt.Sprintf("call_%d_%d", i, j)
				}
				msg.Parts = append(msg.Parts, Part{Kind: ToolCall, ID: id, Name: tc.Function.Name, Args: argsObject(tc.Function.Arguments)})
				pending = append(pending, open{id, tc.Function.Name})
			}
			out.msgs = append(out.msgs, msg)
		case "tool":
			id := m.ToolCallID
			pick := -1
			for j, c := range pending {
				if id != "" && c.id == id || id == "" && m.ToolName != "" && c.name == m.ToolName {
					pick = j
					break
				}
			}
			if pick < 0 && id == "" && len(pending) > 0 {
				pick = 0
			}
			if pick >= 0 {
				id = pending[pick].id
				pending = append(pending[:pick], pending[pick+1:]...)
			}
			if id == "" {
				return ollamaDecoded{}, fmt.Errorf("aiconv: messages[%d]: a tool result with no tool call before it", i)
			}
			results = append(results, Part{
				Kind: ToolResult, CallID: id, Name: m.ToolName, Text: m.Content, Images: ollamaImages(m.Images),
			})
		default:
			return ollamaDecoded{}, fmt.Errorf("aiconv: messages[%d]: unknown role %q", i, m.Role)
		}
	}
	flush()
	return out, nil
}

func ollamaUserParts(text string, images []string) []Part {
	var parts []Part
	if text != "" {
		parts = append(parts, Part{Kind: Text, Text: text})
	}
	parts = append(parts, ollamaImages(images)...)
	return parts
}

func ollamaImages(images []string) []Part {
	var parts []Part
	for _, img := range images {
		if media, data, ok := splitDataURL(img); ok {
			parts = append(parts, Part{Kind: Image, MediaType: mediaOr(media, sniffImage(data)), Data: data})
			continue
		}
		parts = append(parts, Part{Kind: Image, MediaType: sniffImage(img), Data: img})
	}
	return parts
}

func (t *Turn) readOllamaThink(raw json.RawMessage) error {
	if blank(raw) {
		return nil
	}
	var b bool
	if json.Unmarshal(raw, &b) == nil {
		if b {
			t.Reasoning.On = true
		} else {
			t.Reasoning.Off = true
		}
		return nil
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		if strings.EqualFold(s, "true") {
			t.Reasoning.On = true
			return nil
		}
		if e := normEffort(s); e == "none" || strings.EqualFold(s, "false") {
			t.Reasoning.Off = true
			t.Reasoning.Effort = "none"
			return nil
		} else if e != "" {
			t.Reasoning.On = true
			t.Reasoning.Effort = e
			return nil
		}
	}
	return fmt.Errorf("aiconv: invalid ollama think value")
}

func (t *Turn) readOllamaOptions(opts map[string]json.RawMessage) {
	for k, raw := range opts {
		if !ollamaKnown[k] {
			if t.Native.Ollama.Options == nil {
				t.Native.Ollama.Options = map[string]json.RawMessage{}
			}
			t.Native.Ollama.Options[k] = raw
			continue
		}
		switch k {
		case "temperature":
			if n, ok := rawFloat(raw); ok {
				t.Temperature = &n
			}
		case "top_p":
			if n, ok := rawFloat(raw); ok {
				t.TopP = &n
			}
		case "frequency_penalty":
			if n, ok := rawFloat(raw); ok {
				t.FrequencyPenalty = &n
			}
		case "presence_penalty":
			if n, ok := rawFloat(raw); ok {
				t.PresencePenalty = &n
			}
		case "top_k":
			if n, ok := rawFloat(raw); ok {
				i := int(n)
				t.TopK = &i
			}
		case "seed":
			if n, ok := rawFloat(raw); ok {
				i := int(n)
				t.Seed = &i
			}
		case "num_predict":
			if n, ok := rawFloat(raw); ok && n > 0 {
				t.MaxTokens = int(n)
			}
		case "stop":
			t.Stop = decodeStrings(raw)
		}
	}
}

func rawFloat(raw json.RawMessage) (float64, bool) {
	var n float64
	if json.Unmarshal(raw, &n) != nil {
		return 0, false
	}
	return n, true
}

func ollamaFormat(raw json.RawMessage) *Format {
	if blank(raw) {
		return nil
	}
	if s, ok := asString(raw); ok {
		if s == "json" {
			return &Format{Type: "json_object"}
		}
		return nil
	}
	if raw[0] == '{' {
		return &Format{Type: "json_schema", Name: "response", Schema: raw}
	}
	return nil
}

func encodeOllamaTurn(t Turn, opt *Options) ([]byte, error) {
	if opt.generate() {
		return encodeOllamaGenerate(t, opt)
	}
	var msgs []map[string]any
	for _, in := range t.Instructions {
		msgs = append(msgs, map[string]any{"role": "system", "content": in.Text})
	}
	for _, m := range t.Messages {
		got, err := ollamaWireMessages(m, opt)
		if err != nil {
			return nil, err
		}
		msgs = append(msgs, got...)
	}
	out := map[string]any{"model": t.Model, "messages": msgs, "stream": t.Stream}
	if tools := chatTools(t); len(tools) > 0 {
		out["tools"] = tools
	}
	if f := ollamaFormatOut(t.Format); f != nil {
		out["format"] = f
	}
	if o := ollamaOptions(t, opt); len(o) > 0 {
		out["options"] = o
	}
	if think := ollamaThink(t.Reasoning); think != nil {
		out["think"] = think
	}
	return marshal(out)
}

func encodeOllamaGenerate(t Turn, opt *Options) ([]byte, error) {
	for _, m := range t.Messages {
		for _, p := range m.Parts {
			if p.Kind == ToolCall || p.Kind == ToolResult || m.Role == "assistant" {
				return nil, fmt.Errorf("aiconv: ollama generate cannot carry tool calls or assistant turns")
			}
		}
	}
	var prompt strings.Builder
	var images []string
	for _, m := range t.Messages {
		for _, p := range m.Parts {
			switch p.Kind {
			case Text, Search:
				if p.Kind == Search {
					prompt.WriteString(searchText(p))
				} else {
					prompt.WriteString(p.Text)
				}
			case Image:
				b64, note, err := ollamaInline(p, opt)
				if err != nil {
					return nil, err
				}
				if b64 != "" {
					images = append(images, b64)
				}
				prompt.WriteString(note)
			case File:
				note, err := fileNote(p, Ollama, opt)
				if err != nil {
					return nil, err
				}
				prompt.WriteString(note)
			}
		}
	}
	out := map[string]any{"model": t.Model, "prompt": prompt.String(), "stream": t.Stream}
	if sys := instructionText(t.Instructions); sys != "" {
		out["system"] = sys
	}
	if len(images) > 0 {
		out["images"] = images
	}
	if f := ollamaFormatOut(t.Format); f != nil {
		out["format"] = f
	}
	if o := ollamaOptions(t, opt); len(o) > 0 {
		out["options"] = o
	}
	if think := ollamaThink(t.Reasoning); think != nil {
		out["think"] = think
	}
	return marshal(out)
}

func ollamaWireMessages(m Message, opt *Options) ([]map[string]any, error) {
	if m.Role == "assistant" {
		msg := map[string]any{"role": "assistant"}
		var text, think strings.Builder
		var calls []ollamaCall
		for _, p := range m.Parts {
			switch p.Kind {
			case Text:
				text.WriteString(p.Text)
			case Search:
				text.WriteString(searchText(p))
			case Thinking:
				think.WriteString(p.Text)
			case ToolCall:
				calls = append(calls, ollamaCallOut(len(calls), p))
			case Image, File:
				return nil, &RepresentError{Protocol: Ollama, Kind: p.Kind, Reason: "assistant messages carry text, thinking, and tool calls"}
			}
		}
		msg["content"] = text.String()
		if think.Len() > 0 {
			msg["thinking"] = think.String()
		}
		if len(calls) > 0 {
			msg["tool_calls"] = calls
		}
		return []map[string]any{msg}, nil
	}
	var out []map[string]any
	var text strings.Builder
	var images []string
	for _, p := range m.Parts {
		switch p.Kind {
		case ToolResult:
			msg := map[string]any{"role": "tool", "content": p.Text, "tool_call_id": p.CallID}
			if p.Name != "" {
				msg["tool_name"] = p.Name
			}
			out = append(out, msg)
			for _, im := range p.Images {
				b64, note, err := ollamaInline(im, opt)
				if err != nil {
					return nil, err
				}
				if note != "" {
					text.WriteString(note)
				}
				if b64 != "" {
					images = append(images, b64)
				}
			}
		case Text:
			text.WriteString(p.Text)
		case Search:
			text.WriteString(searchText(p))
		case Image:
			b64, note, err := ollamaInline(p, opt)
			if err != nil {
				return nil, err
			}
			text.WriteString(note)
			if b64 != "" {
				images = append(images, b64)
			}
		case File:
			note, err := fileNote(p, Ollama, opt)
			if err != nil {
				return nil, err
			}
			text.WriteString(note)
		}
	}
	if text.Len() > 0 || len(images) > 0 {
		msg := map[string]any{"role": "user", "content": text.String()}
		if len(images) > 0 {
			msg["images"] = images
		}
		out = append(out, msg)
	}
	return out, nil
}

func ollamaCallOut(i int, p Part) ollamaCall {
	var c ollamaCall
	c.ID = callID(p.ID)
	c.Function.Index = i
	c.Function.Name = p.Name
	c.Function.Arguments = argsObject(p.Args)
	return c
}

func ollamaInline(p Part, opt *Options) (string, string, error) {
	if p.Data != "" {
		return p.Data, "", nil
	}
	if media, data, ok := splitDataURL(p.URL); ok {
		_ = media
		return data, "", nil
	}
	if p.URL != "" {
		if opt.mediaError() {
			return "", "", &RepresentError{Protocol: Ollama, Kind: Image, Reason: "only inline base64 images"}
		}
		return "", attachmentText(p), nil
	}
	return "", "", nil
}

func ollamaOptions(t Turn, opt *Options) map[string]any {
	out := map[string]any{}
	for k, v := range t.Native.Ollama.Options {
		out[k] = v
	}
	if !opt.rejectTemp() {
		if t.Temperature != nil {
			out["temperature"] = *t.Temperature
		}
		if t.TopP != nil {
			out["top_p"] = *t.TopP
		}
	}
	if t.TopK != nil {
		out["top_k"] = *t.TopK
	}
	if t.Seed != nil {
		out["seed"] = *t.Seed
	}
	if t.FrequencyPenalty != nil {
		out["frequency_penalty"] = *t.FrequencyPenalty
	}
	if t.PresencePenalty != nil {
		out["presence_penalty"] = *t.PresencePenalty
	}
	if t.MaxTokens > 0 {
		out["num_predict"] = t.MaxTokens
	}
	if len(t.Stop) > 0 {
		out["stop"] = t.Stop
	}
	return out
}

func ollamaThink(r Reasoning) any {
	if r.Off {
		return false
	}
	if r.Effort != "" && r.Effort != "none" {
		return r.Effort
	}
	if r.On {
		return true
	}
	return nil
}

func ollamaFormatOut(f *Format) any {
	if f == nil {
		return nil
	}
	switch f.Type {
	case "json_object":
		return "json"
	case "json_schema":
		if len(bytesTrim(f.Schema)) > 0 {
			return f.Schema
		}
	}
	return nil
}

func decodeOllamaReply(body []byte) (Reply, error) {
	var o struct {
		Model    string          `json:"model"`
		Message  *ollamaMsg      `json:"message"`
		Response string          `json:"response"`
		Thinking string          `json:"thinking"`
		Done     bool            `json:"done"`
		Reason   string          `json:"done_reason"`
		Prompt   int             `json:"prompt_eval_count"`
		Eval     int             `json:"eval_count"`
		Error    json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal(body, &o); err != nil {
		return Reply{}, fmt.Errorf("aiconv: invalid ollama reply: %w", err)
	}
	if !blank(o.Error) && o.Message == nil && o.Response == "" {
		return Reply{}, wireMessage(Ollama, o.Error)
	}
	var parts []Part
	if o.Message != nil {
		if o.Message.Thinking != "" {
			parts = append(parts, Part{Kind: Thinking, Text: o.Message.Thinking})
		}
		if o.Message.Content != "" {
			parts = append(parts, Part{Kind: Text, Text: o.Message.Content})
		}
		for i, tc := range o.Message.ToolCalls {
			id := tc.ID
			if id == "" {
				id = fmt.Sprintf("call_0_%d", i)
			}
			parts = append(parts, Part{Kind: ToolCall, ID: id, Name: tc.Function.Name, Args: argsObject(tc.Function.Arguments)})
		}
	} else {
		if o.Thinking != "" {
			parts = append(parts, Part{Kind: Thinking, Text: o.Thinking})
		}
		if o.Response != "" {
			parts = append(parts, Part{Kind: Text, Text: o.Response})
		}
	}
	if len(parts) == 0 && o.Reason == "" && !o.Done {
		return Reply{}, fmt.Errorf("aiconv: ollama reply has no message")
	}
	return Reply{
		Model: o.Model, Parts: parts, Stop: stopFromOllama(o.Reason),
		Usage: Usage{Input: o.Prompt, Output: o.Eval},
	}, nil
}

func encodeOllamaReply(r Reply, opt *Options) ([]byte, error) {
	return marshal(ollamaObject(r, opt, true))
}

func ollamaObject(r Reply, opt *Options, done bool) map[string]any {
	out := map[string]any{"model": r.Model, "created_at": time.Now().UTC().Format(time.RFC3339Nano), "done": done}
	var text, think strings.Builder
	var calls []ollamaCall
	for _, p := range r.Parts {
		switch p.Kind {
		case Text:
			text.WriteString(p.Text)
		case Search:
			text.WriteString(searchText(p))
		case Thinking:
			think.WriteString(p.Text)
		case ToolCall:
			calls = append(calls, ollamaCallOut(len(calls), p))
		case Image:
			text.WriteString(imageFallback(Event{Text: p.Data, MediaType: p.MediaType, URL: p.URL}))
		}
	}
	if opt.generate() {
		out["response"] = text.String()
		if think.Len() > 0 {
			out["thinking"] = think.String()
		}
	} else {
		msg := map[string]any{"role": "assistant", "content": text.String()}
		if think.Len() > 0 {
			msg["thinking"] = think.String()
		}
		if len(calls) > 0 {
			msg["tool_calls"] = calls
		}
		out["message"] = msg
	}
	if done {
		out["done_reason"] = stopToOllama(r.Stop)
		out["prompt_eval_count"] = r.Usage.Prompt()
		out["eval_count"] = r.Usage.Output
	}
	return out
}

type ollamaDecoder struct{ saw bool }

func (d *ollamaDecoder) consume(_, data string, emit func(Event) error) error {
	var o struct {
		Model    string     `json:"model"`
		Message  *ollamaMsg `json:"message"`
		Response string     `json:"response"`
		Thinking string     `json:"thinking"`
		Done     bool       `json:"done"`
		Reason   string     `json:"done_reason"`
		Prompt   int        `json:"prompt_eval_count"`
		Eval     int        `json:"eval_count"`
		Error    string     `json:"error"`
	}
	if err := json.Unmarshal([]byte(data), &o); err != nil {
		return fmt.Errorf("aiconv: invalid ollama event: %w", err)
	}
	if o.Error != "" {
		return emit(Event{Kind: evError, Text: o.Error})
	}
	if o.Model != "" && !d.saw {
		if err := emit(Event{Kind: evStart, Model: o.Model}); err != nil {
			return err
		}
	}
	think, text := o.Thinking, o.Response
	var calls []ollamaCall
	if o.Message != nil {
		if o.Message.Thinking != "" {
			think = o.Message.Thinking
		}
		text = o.Message.Content
		calls = o.Message.ToolCalls
	}
	if think != "" {
		d.saw = true
		if err := emit(Event{Kind: evThink, Text: think}); err != nil {
			return err
		}
	}
	if text != "" {
		d.saw = true
		if err := emit(Event{Kind: evText, Text: text}); err != nil {
			return err
		}
	}
	for i, tc := range calls {
		d.saw = true
		id := tc.ID
		if id == "" {
			id = fmt.Sprintf("call_0_%d", i)
		}
		if err := emit(Event{Kind: evToolStart, Index: i, HasIndex: true, ID: id, Name: tc.Function.Name}); err != nil {
			return err
		}
		if err := emit(Event{Kind: evToolArgs, Index: i, HasIndex: true, Text: argsString(tc.Function.Arguments)}); err != nil {
			return err
		}
	}
	if o.Prompt > 0 || o.Eval > 0 {
		if err := emit(Event{Kind: evUsage, Usage: Usage{Input: o.Prompt, Output: o.Eval}}); err != nil {
			return err
		}
	}
	if o.Done {
		return emit(Event{Kind: evStop, Stop: stopFromOllama(o.Reason)})
	}
	return nil
}

type ollamaEncoder struct {
	w      *ndW
	opt    *Options
	model  string
	text   strings.Builder
	think  strings.Builder
	calls  []Part
	args   []strings.Builder
	usage  Usage
	stop   string
	closed bool
	cur    int
}

func newOllamaEncoder(w *ndW, opt *Options) *ollamaEncoder {
	return &ollamaEncoder{w: w, opt: opt, cur: -1}
}

func (e *ollamaEncoder) emit(ev Event) error {
	if e.closed {
		return nil
	}
	switch ev.Kind {
	case evStart:
		if ev.Model != "" {
			e.model = ev.Model
		}
	case evText:
		if ev.Text == "" {
			return nil
		}
		e.text.WriteString(ev.Text)
		return e.partial(ev.Text, "")
	case evThink:
		if ev.Text == "" {
			return nil
		}
		e.think.WriteString(ev.Text)
		return e.partial("", ev.Text)
	case evToolStart:
		e.cur = len(e.calls)
		if ev.HasIndex && ev.Index >= 0 {
			for len(e.calls) <= ev.Index {
				e.calls = append(e.calls, Part{Kind: ToolCall})
				e.args = append(e.args, strings.Builder{})
			}
			e.cur = ev.Index
		} else {
			e.calls = append(e.calls, Part{Kind: ToolCall})
			e.args = append(e.args, strings.Builder{})
		}
		if ev.ID != "" {
			e.calls[e.cur].ID = ev.ID
		}
		if ev.Name != "" {
			e.calls[e.cur].Name = ev.Name
		}
	case evToolArgs:
		idx := e.cur
		if ev.HasIndex && ev.Index >= 0 && ev.Index < len(e.args) {
			idx = ev.Index
		}
		if idx < 0 {
			return nil
		}
		e.args[idx].WriteString(ev.Text)
	case evImage:
		return e.emit(Event{Kind: evText, Text: imageFallback(ev)})
	case evSearch:
		return e.emit(Event{Kind: evText, Text: searchText(Part{Text: ev.Text, Hits: ev.Hits})})
	case evUsage:
		e.usage.merge(ev.Usage)
	case evStop:
		e.stop = ev.Stop
		return e.close()
	case evError:
		e.closed = true
		return e.w.send(map[string]any{"error": ev.Text})
	}
	return nil
}

func (e *ollamaEncoder) partial(text, think string) error {
	e.model = e.opt.model(e.model)
	msg := map[string]any{"model": e.model, "created_at": time.Now().UTC().Format(time.RFC3339Nano), "done": false}
	if e.opt.generate() {
		msg["response"] = text
		if think != "" {
			msg["thinking"] = think
		}
	} else {
		m := map[string]any{"role": "assistant", "content": text}
		if think != "" {
			m["thinking"] = think
		}
		msg["message"] = m
	}
	return e.w.send(msg)
}

func (e *ollamaEncoder) close() error {
	if e.closed {
		return nil
	}
	e.closed = true
	r := Reply{Model: e.opt.model(e.model), Stop: e.stop, Usage: e.usage}
	for i, p := range e.calls {
		if p.Name == "" && (i >= len(e.args) || e.args[i].Len() == 0) {
			continue
		}
		if i < len(e.args) {
			p.Args = parseArgs(e.args[i].String())
		}
		r.Parts = append(r.Parts, p)
	}
	// Deltas already carried the text. The done line carries tool calls and counts.
	return e.w.send(ollamaObject(r, e.opt, true))
}

func (e *ollamaEncoder) finish() error {
	if e.closed {
		return nil
	}
	return e.close()
}
