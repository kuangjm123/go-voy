package aiconv

import (
	"encoding/json"
	"fmt"
	"strings"
)

type chatMsg struct {
	Role             string          `json:"role"`
	Content          json.RawMessage `json:"content"`
	ReasoningContent json.RawMessage `json:"reasoning_content"`
	Reasoning        json.RawMessage `json:"reasoning"`
	ReasoningDetails json.RawMessage `json:"reasoning_details"`
	ExtraContent     json.RawMessage `json:"extra_content,omitempty"`
	ToolCalls        []chatCall      `json:"tool_calls"`
	ToolCallID       string          `json:"tool_call_id"`
}

type chatCall struct {
	Index        *int            `json:"index,omitempty"`
	ID           string          `json:"id,omitempty"`
	Type         string          `json:"type,omitempty"`
	ExtraContent json.RawMessage `json:"extra_content,omitempty"`
	Function     struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type chatTool struct {
	Type     string `json:"type"`
	Function *struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		Parameters  json.RawMessage `json:"parameters"`
		Strict      *bool           `json:"strict"`
	} `json:"function"`
}

type chatBody struct {
	Model               string            `json:"model"`
	Messages            []chatMsg         `json:"messages"`
	Tools               []json.RawMessage `json:"tools"`
	ToolChoice          json.RawMessage   `json:"tool_choice"`
	WebSearchOptions    json.RawMessage   `json:"web_search_options"`
	MaxTokens           int               `json:"max_tokens"`
	MaxCompletionTokens int               `json:"max_completion_tokens"`
	Temperature         *float64          `json:"temperature"`
	TopP                *float64          `json:"top_p"`
	Stop                json.RawMessage   `json:"stop"`
	Stream              bool              `json:"stream"`
	ReasoningEffort     string            `json:"reasoning_effort"`
	Reasoning           json.RawMessage   `json:"reasoning"`
	OutputConfig        json.RawMessage   `json:"output_config"`
	Thinking            json.RawMessage   `json:"thinking"`
	Parallel            *bool             `json:"parallel_tool_calls"`
	ServiceTier         string            `json:"service_tier"`
	PromptCacheKey      string            `json:"prompt_cache_key"`
	ResponseFormat      json.RawMessage   `json:"response_format"`
	Seed                *int              `json:"seed"`
	FrequencyPenalty    *float64          `json:"frequency_penalty"`
	PresencePenalty     *float64          `json:"presence_penalty"`
}

func decodeChatTurn(body []byte) (Turn, error) {
	var c chatBody
	if err := json.Unmarshal(body, &c); err != nil {
		return Turn{}, fmt.Errorf("aiconv: invalid chat request: %w", err)
	}
	if len(c.Messages) == 0 {
		return Turn{}, fmt.Errorf("aiconv: chat request has no messages")
	}
	effort, budget, off := chatEffort(c)
	maxTok := c.MaxCompletionTokens
	if maxTok == 0 {
		maxTok = c.MaxTokens
	}
	t := Turn{
		Model: c.Model, Stream: c.Stream, MaxTokens: maxTok,
		Temperature: c.Temperature, TopP: c.TopP, Stop: decodeStrings(c.Stop),
		Seed: c.Seed, FrequencyPenalty: c.FrequencyPenalty, PresencePenalty: c.PresencePenalty,
		Parallel: c.Parallel, ServiceTier: c.ServiceTier, CacheKey: c.PromptCacheKey,
		ToolChoice: decodeToolChoice(c.ToolChoice), Format: decodeChatFormat(c.ResponseFormat),
		WebSearch: !blank(c.WebSearchOptions),
		Reasoning: Reasoning{On: (effort != "" && effort != "none") || budget != nil, Off: off, Effort: effort, Budget: budget},
	}
	var pending []Part
	flushTools := func() {
		if len(pending) == 0 {
			return
		}
		t.Messages = append(t.Messages, Message{Role: "user", Parts: pending})
		pending = nil
	}
	for i, m := range c.Messages {
		switch strings.ToLower(m.Role) {
		case "system", "developer":
			flushTools()
			text, _ := asString(m.Content)
			if text == "" {
				text = joinBlockText(chatContent(m.Content))
			}
			// Chat has no developer role: both spell system for every other
			// protocol. Same-protocol passthrough keeps the original bytes.
			t.Instructions = append(t.Instructions, Instruction{Role: "system", Text: text})
		case "user":
			flushTools()
			t.Messages = append(t.Messages, Message{Role: "user", Parts: chatContent(m.Content)})
		case "assistant":
			flushTools()
			t.Messages = append(t.Messages, Message{Role: "assistant", Parts: assistantChat(m)})
		case "tool":
			out, images := toolContent(m.Content)
			pending = append(pending, Part{Kind: ToolResult, CallID: m.ToolCallID, Text: out, Images: images})
		default:
			return Turn{}, fmt.Errorf("aiconv: messages[%d]: unknown role %q", i, m.Role)
		}
	}
	flushTools()
	for _, raw := range c.Tools {
		search, kept, fn, ok := chatToolOf(raw)
		if search {
			t.WebSearch = true
		}
		if kept != nil {
			t.Native.Gemini.Tools = append(t.Native.Gemini.Tools, kept)
		}
		if ok {
			t.Tools = append(t.Tools, fn)
		}
	}
	return t, nil
}

func chatEffort(c chatBody) (string, *int, bool) {
	if e := strings.TrimSpace(c.ReasoningEffort); e != "" {
		if strings.EqualFold(e, "none") {
			return "none", nil, true
		}
		return normEffort(e), nil, false
	}
	var o struct {
		Effort string `json:"effort"`
	}
	for _, raw := range []json.RawMessage{c.Reasoning, c.OutputConfig} {
		if json.Unmarshal(raw, &o) == nil && strings.TrimSpace(o.Effort) != "" {
			if strings.EqualFold(o.Effort, "none") {
				return "none", nil, true
			}
			if e := normEffort(o.Effort); e != "" {
				return e, nil, false
			}
		}
	}
	var th struct {
		Type   string `json:"type"`
		Budget int    `json:"budget_tokens"`
	}
	if json.Unmarshal(c.Thinking, &th) == nil {
		if th.Type == "disabled" {
			return "", nil, true
		}
		if th.Type == "enabled" && th.Budget > 0 {
			b := th.Budget
			return "", &b, false
		}
	}
	return "", nil, false
}

func decodeChatFormat(raw json.RawMessage) *Format {
	if blank(raw) {
		return nil
	}
	var f struct {
		Type       string `json:"type"`
		JSONSchema struct {
			Name   string          `json:"name"`
			Schema json.RawMessage `json:"schema"`
			Strict *bool           `json:"strict"`
		} `json:"json_schema"`
	}
	if json.Unmarshal(raw, &f) != nil {
		return nil
	}
	switch f.Type {
	case "json_object":
		return &Format{Type: "json_object"}
	case "json_schema":
		out := &Format{Type: "json_schema", Name: f.JSONSchema.Name, Schema: f.JSONSchema.Schema}
		if f.JSONSchema.Strict != nil {
			out.Strict = *f.JSONSchema.Strict
		}
		return out
	default:
		return nil
	}
}

func assistantChat(m chatMsg) []Part {
	var parts []Part
	if think := firstText(m.ReasoningContent, m.Reasoning, m.ReasoningDetails); think != "" {
		parts = append(parts, Part{Kind: Thinking, Text: think})
	}
	parts = append(parts, chatContent(m.Content)...)
	for _, tc := range m.ToolCalls {
		sig := googleSignature(tc.ExtraContent)
		parts = append(parts, Part{
			Kind: ToolCall, ID: tc.ID, Name: tc.Function.Name,
			Args: parseArgs(tc.Function.Arguments), Signature: sig, SignedBy: signatureBy(sig, "gemini"),
		})
	}
	return parts
}

func firstText(raws ...json.RawMessage) string {
	for _, raw := range raws {
		if s := reasoningText(raw); s != "" {
			return s
		}
	}
	return ""
}

func googleSignature(extra json.RawMessage) string {
	var v struct {
		Google struct {
			ThoughtSignature string `json:"thought_signature"`
		} `json:"google"`
	}
	_ = json.Unmarshal(extra, &v)
	return v.Google.ThoughtSignature
}

func chatContent(raw json.RawMessage) []Part {
	if blank(raw) {
		return nil
	}
	if s, ok := asString(raw); ok {
		if s == "" {
			return nil
		}
		return []Part{{Kind: Text, Text: s}}
	}
	var blocks []map[string]json.RawMessage
	if json.Unmarshal(raw, &blocks) != nil {
		return nil
	}
	var parts []Part
	for _, b := range blocks {
		typ, _ := asString(b["type"])
		switch typ {
		case "text":
			if s, ok := asString(b["text"]); ok && s != "" {
				parts = append(parts, Part{Kind: Text, Text: s})
			}
		case "image_url":
			parts = append(parts, imageFromChat(b["image_url"]))
		case "image":
			parts = append(parts, imageFromAnthropicSource(b["source"]))
		case "file":
			parts = append(parts, fileFromChat(b["file"]))
		case "input_audio":
			parts = append(parts, audioFromChat(b["input_audio"]))
		default:
			if s, ok := asString(b["text"]); ok && s != "" {
				parts = append(parts, Part{Kind: Text, Text: s})
			}
		}
	}
	return parts
}

func imageFromChat(raw json.RawMessage) Part {
	if s, ok := asString(raw); ok {
		return imagePartFromURL(s, "")
	}
	var o struct {
		URL    string `json:"url"`
		Detail string `json:"detail"`
	}
	_ = json.Unmarshal(raw, &o)
	p := imagePartFromURL(o.URL, o.Detail)
	return p
}

func fileFromChat(raw json.RawMessage) Part {
	var o struct {
		FileData string `json:"file_data"`
		FileID   string `json:"file_id"`
		Filename string `json:"filename"`
	}
	_ = json.Unmarshal(raw, &o)
	p := Part{Kind: File, Name: o.Filename}
	if media, data, ok := splitDataURL(o.FileData); ok {
		p.MediaType = media
		p.Data = data
		return p
	}
	if o.FileID != "" {
		p.URL = o.FileID
	}
	return p
}

func audioFromChat(raw json.RawMessage) Part {
	var o struct {
		Data   string `json:"data"`
		Format string `json:"format"`
	}
	_ = json.Unmarshal(raw, &o)
	mt := "audio/wav"
	if o.Format != "" && !strings.Contains(o.Format, "/") {
		mt = "audio/" + o.Format
	} else if o.Format != "" {
		mt = o.Format
	}
	return Part{Kind: File, MediaType: mt, Data: o.Data}
}

func toolContent(raw json.RawMessage) (string, []Part) {
	if s, ok := asString(raw); ok {
		return s, nil
	}
	parts := chatContent(raw)
	var text strings.Builder
	var images []Part
	for _, p := range parts {
		switch p.Kind {
		case Text:
			text.WriteString(p.Text)
		case Image:
			images = append(images, p)
		default:
			if p.Text != "" {
				text.WriteString(p.Text)
			}
		}
	}
	return text.String(), images
}

func joinTextParts(parts []Part) string {
	var b strings.Builder
	for _, p := range parts {
		if p.Kind == Text {
			b.WriteString(p.Text)
		}
	}
	return b.String()
}

func chatToolOf(raw json.RawMessage) (search bool, kept json.RawMessage, fn Tool, ok bool) {
	var t chatTool
	if json.Unmarshal(raw, &t) != nil {
		return false, nil, Tool{}, false
	}
	typ := strings.ToLower(t.Type)
	if strings.HasPrefix(typ, "web_search") || typ == "google_search" {
		return true, nil, Tool{}, false
	}
	if kept, search, yes := googleToolRaw(raw, typ); yes {
		return search, kept, Tool{}, false
	}
	if t.Function == nil || t.Function.Name == "" {
		return false, nil, Tool{}, false
	}
	fn = Tool{Name: t.Function.Name, Description: t.Function.Description, Schema: t.Function.Parameters}
	if t.Function.Strict != nil {
		fn.Strict = *t.Function.Strict
		fn.StrictSaid = true
	}
	return false, nil, fn, true
}

func signatureBy(sig, by string) string {
	if sig == "" {
		return ""
	}
	return by
}

func googleToolRaw(raw json.RawMessage, typ string) (json.RawMessage, bool, bool) {
	switch typ {
	case "url_context", "urlcontext":
		return json.RawMessage(`{"urlContext":{}}`), false, true
	case "code_execution", "codeexecution":
		return json.RawMessage(`{"codeExecution":{}}`), false, true
	case "google_maps", "googlemaps":
		return json.RawMessage(`{"googleMaps":{}}`), false, true
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(raw, &obj) != nil {
		return nil, false, false
	}
	for _, k := range []string{"googleSearch", "google_search"} {
		if _, ok := obj[k]; ok {
			return nil, true, true
		}
	}
	for from, to := range map[string]string{"url_context": "urlContext", "urlContext": "urlContext", "code_execution": "codeExecution", "codeExecution": "codeExecution", "google_maps": "googleMaps", "googleMaps": "googleMaps"} {
		if _, ok := obj[from]; ok {
			b, _ := json.Marshal(map[string]any{to: map[string]any{}})
			return b, false, true
		}
	}
	return nil, false, false
}

func encodeChatTurn(t Turn, opt *Options) ([]byte, error) {
	var msgs []map[string]any
	for _, in := range t.Instructions {
		// Chat has no developer role; decoded developer text is folded into
		// system by decodeChatTurn.
		msgs = append(msgs, map[string]any{"role": "system", "content": in.Text})
	}
	for _, m := range t.Messages {
		got, err := chatMessages(m, opt)
		if err != nil {
			return nil, err
		}
		msgs = append(msgs, got...)
	}
	if msgs == nil {
		msgs = []map[string]any{}
	}
	out := map[string]any{"model": t.Model, "messages": msgs, "stream": t.Stream}
	if t.Stream {
		out["stream_options"] = map[string]any{"include_usage": true}
	}
	if t.CacheKey != "" {
		out["prompt_cache_key"] = t.CacheKey
	}
	if t.ServiceTier != "" {
		out["service_tier"] = t.ServiceTier
	}
	if t.MaxTokens > 0 {
		out["max_tokens"] = t.MaxTokens
	}
	if !opt.rejectTemp() {
		if t.Temperature != nil {
			out["temperature"] = *t.Temperature
		}
		if t.TopP != nil {
			out["top_p"] = *t.TopP
		}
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
	if len(t.Stop) == 1 {
		out["stop"] = t.Stop[0]
	} else if len(t.Stop) > 1 {
		out["stop"] = t.Stop
	}
	if t.Parallel != nil {
		out["parallel_tool_calls"] = *t.Parallel
	}
	if t.Reasoning.Off {
		out["reasoning_effort"] = "none"
	} else if t.Reasoning.Effort != "" && t.Reasoning.Effort != "none" {
		out["reasoning_effort"] = t.Reasoning.Effort
	} else if t.Reasoning.Budget != nil {
		out["thinking"] = map[string]any{"type": "enabled", "budget_tokens": *t.Reasoning.Budget}
	}
	if f := chatFormat(t.Format); f != nil {
		out["response_format"] = f
	}
	if t.WebSearch && t.ToolChoice != "none" {
		out["web_search_options"] = map[string]any{}
	}
	tools := chatTools(t)
	if t.ToolChoice == "none" {
		out["tool_choice"] = "none"
	} else if len(tools) > 0 {
		out["tools"] = tools
		if c := chatChoice(t.ToolChoice); c != nil {
			out["tool_choice"] = c
		}
	}
	return marshal(out)
}

func chatChoice(choice string) any {
	switch choice {
	case "", "auto":
		return nil
	case "none":
		return "none"
	case "required":
		return "required"
	}
	if name, ok := strings.CutPrefix(choice, "name:"); ok && name != "" {
		return map[string]any{"type": "function", "function": map[string]any{"name": name}}
	}
	return nil
}

func chatFormat(f *Format) any {
	if f == nil {
		return nil
	}
	switch f.Type {
	case "json_object":
		return map[string]any{"type": "json_object"}
	case "json_schema":
		js := map[string]any{"name": f.Name, "schema": f.Schema}
		if f.Name == "" {
			js["name"] = "response"
		}
		if f.Strict {
			js["strict"] = true
		}
		return map[string]any{"type": "json_schema", "json_schema": js}
	default:
		return nil
	}
}

func chatTools(t Turn) []any {
	if t.ToolChoice == "none" {
		return nil
	}
	var out []any
	for _, tool := range t.Tools {
		fn := map[string]any{"name": tool.Name}
		if tool.Description != "" {
			fn["description"] = tool.Description
		}
		if len(bytesTrim(tool.Schema)) > 0 {
			fn["parameters"] = tool.Schema
		}
		if tool.Strict && tool.StrictSaid {
			fn["strict"] = true
		}
		out = append(out, map[string]any{"type": "function", "function": fn})
	}
	return out
}

func chatMessages(m Message, opt *Options) ([]map[string]any, error) {
	if m.Role == "assistant" {
		msg, err := chatAssistant(m, opt)
		if err != nil {
			return nil, err
		}
		return []map[string]any{msg}, nil
	}
	var out []map[string]any
	var content []any
	plain := true
	var text strings.Builder
	var images []any
	for _, p := range m.Parts {
		switch p.Kind {
		case ToolResult:
			body := p.Text
			if n := len(p.Images); n > 0 {
				if strings.TrimSpace(body) != "" {
					body += "\n\n"
				}
				body += toolImageNote(n)
				images = append(images, map[string]any{"type": "text", "text": "[From the result of tool call " + p.CallID + ":]"})
				for _, im := range p.Images {
					images = append(images, chatImage(im))
				}
			}
			out = append(out, map[string]any{"role": "tool", "tool_call_id": callID(p.CallID), "content": body})
		case Text:
			text.WriteString(p.Text)
		case Search:
			text.WriteString(searchText(p))
		case Image:
			plain = false
			content = append(content, chatImage(p))
		case File:
			note, err := fileNote(p, Chat, opt)
			if err != nil {
				return nil, err
			}
			text.WriteString(note)
		}
	}
	if len(images) > 0 {
		content = append(images, content...)
		plain = false
	}
	if text.Len() == 0 && len(content) == 0 {
		return out, nil
	}
	if plain {
		out = append(out, map[string]any{"role": "user", "content": text.String()})
		return out, nil
	}
	if text.Len() > 0 {
		content = append([]any{map[string]any{"type": "text", "text": text.String()}}, content...)
	}
	out = append(out, map[string]any{"role": "user", "content": content})
	return out, nil
}

func chatAssistant(m Message, opt *Options) (map[string]any, error) {
	am := map[string]any{"role": "assistant"}
	var calls []any
	var think strings.Builder
	var text strings.Builder
	var content []any
	richContent := false
	for _, p := range m.Parts {
		switch p.Kind {
		case Thinking:
			think.WriteString(p.Text)
		case Text:
			text.WriteString(p.Text)
		case Search:
			text.WriteString(searchText(p))
		case Image:
			richContent = true
			content = append(content, chatImage(p))
		case File:
			note, err := fileNote(p, Chat, opt)
			if err != nil {
				return nil, err
			}
			text.WriteString(note)
		case ToolCall:
			call := map[string]any{
				"id": callID(p.ID), "type": "function",
				"function": map[string]any{"name": p.Name, "arguments": argsString(p.Args)},
			}
			if p.Signature != "" && p.SignedBy == "gemini" {
				call["extra_content"] = map[string]any{"google": map[string]any{"thought_signature": p.Signature}}
			}
			calls = append(calls, call)
		}
	}
	if richContent {
		if text.Len() > 0 {
			content = append([]any{map[string]any{"type": "text", "text": text.String()}}, content...)
		}
		am["content"] = content
	} else if text.Len() > 0 || len(calls) == 0 {
		am["content"] = text.String()
	}
	if len(calls) > 0 {
		am["tool_calls"] = calls
	}
	if think.Len() > 0 {
		am["reasoning_content"] = think.String()
	}
	return am, nil
}

func decodeChatReply(body []byte) (Reply, error) {
	var c struct {
		ID      string `json:"id"`
		Model   string `json:"model"`
		Choices []struct {
			Message      chatMsg `json:"message"`
			FinishReason string  `json:"finish_reason"`
		} `json:"choices"`
		Usage json.RawMessage `json:"usage"`
	}
	if err := json.Unmarshal(body, &c); err != nil {
		return Reply{}, fmt.Errorf("aiconv: invalid chat reply: %w", err)
	}
	if len(c.Choices) == 0 {
		return Reply{}, fmt.Errorf("aiconv: chat reply has no choices")
	}
	ch := c.Choices[0]
	return Reply{
		ID: c.ID, Model: c.Model, Parts: assistantChat(ch.Message),
		Stop: stopFromChat(ch.FinishReason), Usage: usageFromChat(c.Usage),
	}, nil
}

func encodeChatReply(r Reply, opt *Options) ([]byte, error) {
	msg, err := chatAssistant(Message{Role: "assistant", Parts: r.Parts}, opt)
	if err != nil {
		return nil, err
	}
	id := r.ID
	if id == "" {
		id = "chatcmpl-" + newID()
	}
	out := map[string]any{
		"id": id, "object": "chat.completion", "model": r.Model,
		"choices": []any{map[string]any{"index": 0, "message": msg, "finish_reason": stopToChat(r.Stop)}},
		"usage":   Usage(r.Usage).chat(),
	}
	return marshal(out)
}

type chatDecoder struct {
	started  bool
	hold     map[int]*chatCall
	held     []int
	live     int
	thinking bool
	pending  string
}

func (d *chatDecoder) consume(_, data string, emit func(Event) error) error {
	if data == "[DONE]" {
		return nil
	}
	var chunk struct {
		ID      string `json:"id"`
		Model   string `json:"model"`
		Choices []struct {
			Delta        chatMsg `json:"delta"`
			Message      chatMsg `json:"message"`
			FinishReason string  `json:"finish_reason"`
		} `json:"choices"`
		Usage json.RawMessage `json:"usage"`
		Error json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal([]byte(data), &chunk); err != nil {
		return fmt.Errorf("aiconv: invalid chat event: %w", err)
	}
	if !blank(chunk.Error) {
		return emit(eventError(chunk.Error))
	}
	if !d.started {
		d.started = true
		if err := emit(Event{Kind: evStart, ID: chunk.ID, Model: chunk.Model}); err != nil {
			return err
		}
	}
	if !blank(chunk.Usage) {
		if err := emit(Event{Kind: evUsage, Usage: usageFromChat(chunk.Usage)}); err != nil {
			return err
		}
	}
	if len(chunk.Choices) == 0 {
		return nil
	}
	msg := chunk.Choices[0].Delta
	if len(msg.ToolCalls) == 0 && len(chunk.Choices[0].Message.ToolCalls) > 0 {
		msg = chunk.Choices[0].Message
	} else if blank(msg.Content) && !blank(chunk.Choices[0].Message.Content) {
		msg = chunk.Choices[0].Message
	}
	if think := firstText(msg.ReasoningContent, msg.Reasoning, msg.ReasoningDetails); think != "" {
		if err := d.flushTools(emit); err != nil {
			return err
		}
		if err := emit(Event{Kind: evThink, Text: think}); err != nil {
			return err
		}
	}
	parts := chatContent(msg.Content)
	if thoughtContent(msg) {
		for i, p := range parts {
			if p.Kind == Text {
				parts[i].Kind = Thinking
			}
		}
	}
	if d.thinking || d.pending != "" || beginsThink(msg) {
		parts = d.splitThink(parts)
	}
	for _, p := range parts {
		if p.Kind == Text || p.Kind == Thinking {
			if err := d.flushTools(emit); err != nil {
				return err
			}
		}
		if err := emit(partEvent(p)); err != nil {
			return err
		}
	}
	for _, tc := range msg.ToolCalls {
		idx := 0
		if tc.Index != nil {
			idx = *tc.Index
		}
		if d.hold == nil {
			d.hold = map[int]*chatCall{}
			d.live = -1
		}
		if d.live == -1 || idx == d.live {
			if err := d.liveCall(idx, tc, emit); err != nil {
				return err
			}
			continue
		}
		buf := d.hold[idx]
		if buf == nil {
			cp := tc
			d.hold[idx] = &cp
			d.held = append(d.held, idx)
			continue
		}
		if buf.ID == "" {
			buf.ID = tc.ID
		}
		if buf.Function.Name == "" {
			buf.Function.Name = tc.Function.Name
		}
		if len(buf.ExtraContent) == 0 {
			buf.ExtraContent = tc.ExtraContent
		}
		buf.Function.Arguments += tc.Function.Arguments
	}
	if fr := chunk.Choices[0].FinishReason; fr != "" && fr != "null" {
		if err := d.flushTools(emit); err != nil {
			return err
		}
		return emit(Event{Kind: evStop, Stop: stopFromChat(fr)})
	}
	return nil
}

func (d *chatDecoder) liveCall(idx int, tc chatCall, emit func(Event) error) error {
	if d.live == -1 {
		d.live = idx
	}
	if tc.ID != "" || tc.Function.Name != "" {
		sig := googleSignature(tc.ExtraContent)
		if err := emit(Event{Kind: evToolStart, Index: idx, HasIndex: true, ID: tc.ID, Name: tc.Function.Name, Signature: sig, SignedBy: signatureBy(sig, "gemini")}); err != nil {
			return err
		}
	}
	if tc.Function.Arguments != "" {
		return emit(Event{Kind: evToolArgs, Index: idx, HasIndex: true, Text: tc.Function.Arguments})
	}
	return nil
}

func (d *chatDecoder) flushTools(emit func(Event) error) error {
	d.live = -1
	for _, idx := range d.held {
		tc := d.hold[idx]
		if tc.ID != "" || tc.Function.Name != "" {
			sig := googleSignature(tc.ExtraContent)
			if err := emit(Event{Kind: evToolStart, Index: idx, HasIndex: true, ID: tc.ID, Name: tc.Function.Name, Signature: sig, SignedBy: signatureBy(sig, "gemini")}); err != nil {
				return err
			}
		}
		if tc.Function.Arguments != "" {
			if err := emit(Event{Kind: evToolArgs, Index: idx, HasIndex: true, Text: tc.Function.Arguments}); err != nil {
				return err
			}
		}
	}
	d.hold = nil
	d.held = nil
	return nil
}

func (d *chatDecoder) end(emit func(Event) error) error {
	if d.pending != "" {
		p := d.pending
		d.pending = ""
		if err := emit(Event{Kind: evText, Text: p}); err != nil {
			return err
		}
	}
	return d.flushTools(emit)
}

func beginsThink(m chatMsg) bool {
	s, ok := asString(m.Content)
	if !ok {
		return false
	}
	t := strings.TrimSpace(s)
	return strings.HasPrefix(t, "<think") || strings.HasPrefix("<think", t)
}

func thoughtContent(m chatMsg) bool {
	var v struct {
		Google struct {
			Thought bool `json:"thought"`
		} `json:"google"`
	}
	_ = json.Unmarshal(m.ExtraContent, &v)
	return v.Google.Thought
}

// splitThink moves text inside literal <think>…</think> tags from Text to
// Thinking. A tag may be split across chunks, so a trailing piece that could
// be the start of "<think>" waits in d.pending until the tag is confirmed.
func (d *chatDecoder) splitThink(parts []Part) []Part {
	if len(parts) == 0 || parts[0].Kind != Text {
		return parts
	}
	s := d.pending + parts[0].Text
	d.pending = ""
	var out []Part
	for {
		if d.thinking {
			end := strings.Index(s, "</think>")
			if end < 0 {
				if s != "" {
					out = append(out, Part{Kind: Thinking, Text: s})
				}
				break
			}
			out = append(out, Part{Kind: Thinking, Text: s[:end]})
			s = s[end+len("</think>"):]
			d.thinking = false
			continue
		}
		i := strings.Index(s, "<think>")
		if i >= 0 {
			if i > 0 {
				out = append(out, Part{Kind: Text, Text: s[:i]})
			}
			s = s[i+len("<think>"):]
			d.thinking = true
			continue
		}
		for k := len("<think>") - 1; k >= 1; k-- {
			tag := "<think>"[:k]
			if strings.HasSuffix(s, tag) {
				d.pending = tag
				s = s[:len(s)-k]
				break
			}
		}
		if s != "" {
			out = append(out, Part{Kind: Text, Text: s})
		}
		break
	}
	return append(out, parts[1:]...)
}

func wireText(raw json.RawMessage) string {
	if s, ok := asString(raw); ok {
		return s
	}
	var e struct {
		Message string `json:"message"`
	}
	if json.Unmarshal(raw, &e) == nil && e.Message != "" {
		return e.Message
	}
	return string(raw)
}

func partEvent(p Part) Event {
	switch p.Kind {
	case Text:
		return Event{Kind: evText, Text: p.Text, Signature: p.Signature, SignedBy: p.SignedBy}
	case Thinking:
		return Event{Kind: evThink, Text: p.Text, Signature: p.Signature, SignedBy: p.SignedBy, Sealed: p.Sealed, SealedBy: p.SealedBy}
	case Image:
		return Event{Kind: evImage, Text: p.Data, MediaType: p.MediaType, URL: p.URL}
	case ToolCall:
		return Event{Kind: evToolStart, ID: p.ID, Name: p.Name, Signature: p.Signature, SignedBy: p.SignedBy}
	case Search:
		return Event{Kind: evSearch, Text: p.Text, Hits: p.Hits}
	default:
		return Event{Kind: evText, Text: p.Text}
	}
}

type chatEncoder struct {
	w       *sseW
	opt     *Options
	id      string
	model   string
	started bool
	closed  bool
	usage   Usage
	stop    string
}

func newChatEncoder(w *sseW, opt *Options) *chatEncoder { return &chatEncoder{w: w, opt: opt} }

func (e *chatEncoder) emit(ev Event) error {
	if e.closed {
		return nil
	}
	switch ev.Kind {
	case evStart:
		if ev.ID != "" {
			e.id = ev.ID
		}
		if ev.Model != "" {
			e.model = ev.Model
		}
		e.usage.merge(ev.Usage)
	case evText:
		if ev.Text == "" {
			return nil
		}
		return e.chunk(map[string]any{"content": ev.Text}, nil)
	case evThink, evThinkStart:
		if ev.Text == "" {
			return nil
		}
		return e.chunk(map[string]any{"reasoning_content": ev.Text}, nil)
	case evToolStart:
		delta := map[string]any{"index": ev.Index, "id": callID(ev.ID), "type": "function", "function": map[string]any{"name": ev.Name, "arguments": ""}}
		if ev.Signature != "" && ev.SignedBy == "gemini" {
			delta["extra_content"] = map[string]any{"google": map[string]any{"thought_signature": ev.Signature}}
		}
		return e.chunk(map[string]any{"tool_calls": []any{delta}}, nil)
	case evToolArgs:
		if ev.Text == "" {
			return nil
		}
		delta := map[string]any{"index": ev.Index, "function": map[string]any{"arguments": ev.Text}}
		return e.chunk(map[string]any{"tool_calls": []any{delta}}, nil)
	case evImage:
		return e.chunk(map[string]any{"content": imageFallback(ev)}, nil)
	case evSearch:
		return e.chunk(map[string]any{"content": searchText(Part{Text: ev.Text, Hits: ev.Hits})}, nil)
	case evUsage:
		e.usage.merge(ev.Usage)
	case evStop:
		e.stop = ev.Stop
		return e.close()
	case evError:
		e.closed = true
		return e.w.send("", map[string]any{"error": errorObject(ev, Chat)})
	}
	return nil
}

func (e *chatEncoder) chunk(delta map[string]any, finish any) error {
	if err := e.ensure(); err != nil {
		return err
	}
	return e.w.send("", map[string]any{
		"id": e.id, "object": "chat.completion.chunk", "model": e.model,
		"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": finish}},
	})
}

func (e *chatEncoder) ensure() error {
	if e.started {
		return nil
	}
	e.started = true
	if e.id == "" {
		e.id = "chatcmpl-" + newID()
	}
	e.model = e.opt.model(e.model)
	return e.w.send("", map[string]any{
		"id": e.id, "object": "chat.completion.chunk", "model": e.model,
		"choices": []any{map[string]any{"index": 0, "delta": map[string]any{"role": "assistant"}, "finish_reason": nil}},
	})
}

func (e *chatEncoder) close() error {
	if e.closed {
		return nil
	}
	if err := e.ensure(); err != nil {
		return err
	}
	e.closed = true
	if e.stop == "" {
		e.stop = "stop"
	}
	if err := e.w.send("", map[string]any{
		"id": e.id, "object": "chat.completion.chunk", "model": e.model,
		"choices": []any{map[string]any{"index": 0, "delta": map[string]any{}, "finish_reason": stopToChat(e.stop)}},
		"usage":   e.usage.chat(),
	}); err != nil {
		return err
	}
	_, err := e.w.w.Write([]byte("data: [DONE]\n\n"))
	return err
}

func (e *chatEncoder) finish() error {
	if e.closed {
		return nil
	}
	return e.close()
}

func imageFallback(ev Event) string {
	if ev.Text != "" {
		return dataURL(mediaOr(ev.MediaType, "image/png"), ev.Text, "")
	}
	return attachmentText(Part{MediaType: ev.MediaType, URL: ev.URL})
}
