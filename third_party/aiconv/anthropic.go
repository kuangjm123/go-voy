package aiconv

import (
	"encoding/json"
	"fmt"
	"strings"
)

func imageFromAnthropicSource(raw json.RawMessage) Part {
	var s struct {
		Type      string `json:"type"`
		MediaType string `json:"media_type"`
		Data      string `json:"data"`
		URL       string `json:"url"`
	}
	_ = json.Unmarshal(raw, &s)
	if s.Type == "url" || s.URL != "" && s.Data == "" {
		return imagePartFromURL(s.URL, "")
	}
	p := imagePartFromURL(dataURL(s.MediaType, s.Data, ""), "")
	if s.MediaType != "" {
		p.MediaType = s.MediaType
	}
	return p
}

func decodeAnthropicTurn(body []byte) (Turn, error) {
	var a struct {
		Model    string          `json:"model"`
		System   json.RawMessage `json:"system"`
		Messages []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
		Tools        []json.RawMessage `json:"tools"`
		ToolChoice   json.RawMessage   `json:"tool_choice"`
		MaxTokens    int               `json:"max_tokens"`
		Temperature  *float64          `json:"temperature"`
		TopP         *float64          `json:"top_p"`
		Stop         []string          `json:"stop_sequences"`
		Stream       bool              `json:"stream"`
		Metadata     json.RawMessage   `json:"metadata"`
		OutputConfig json.RawMessage   `json:"output_config"`
		Thinking     json.RawMessage   `json:"thinking"`
		Speed        string            `json:"speed"`
		Safeguards   json.RawMessage   `json:"safeguards"`
	}
	if err := json.Unmarshal(body, &a); err != nil {
		return Turn{}, fmt.Errorf("aiconv: invalid anthropic request: %w", err)
	}
	if len(a.Messages) == 0 {
		return Turn{}, fmt.Errorf("aiconv: anthropic request has no messages")
	}
	t := Turn{
		Model: a.Model, MaxTokens: a.MaxTokens, Temperature: a.Temperature, TopP: a.TopP,
		Stop: a.Stop, Stream: a.Stream, Format: anthropicFormat(a.OutputConfig),
		Native: Native{Anthropic: AnthropicNative{Metadata: a.Metadata, Safeguards: a.Safeguards}},
	}
	if strings.EqualFold(strings.TrimSpace(a.Speed), "fast") {
		t.ServiceTier = "priority"
	}
	if sys := anthropicSystem(a.System); sys != "" {
		t.Instructions = []Instruction{{Role: "system", Text: sys}}
	}
	t.Reasoning = anthropicReasoning(a.Thinking, a.OutputConfig)
	if choice, parallel := anthropicChoice(a.ToolChoice); choice != "" || parallel != nil {
		t.ToolChoice = choice
		if parallel != nil {
			t.Parallel = parallel
		}
	}
	for i, m := range a.Messages {
		role := strings.ToLower(strings.TrimSpace(m.Role))
		parts, err := anthropicBlocks(m.Content)
		if err != nil {
			return Turn{}, fmt.Errorf("aiconv: messages[%d]: %w", i, err)
		}
		// Claude Code 2.1.x puts its environment context in a message with
		// role "system" rather than in the top-level system field. Anthropic's
		// Messages API accepts it, so treat it as instructions for protocols
		// that keep system text outside the conversation.
		if role == "system" || role == "developer" {
			if text := joinTextParts(parts); text != "" {
				t.Instructions = append(t.Instructions, Instruction{Role: role, Text: text})
			}
			continue
		}
		if role != "assistant" && role != "user" {
			return Turn{}, fmt.Errorf("aiconv: messages[%d]: unknown role %q", i, m.Role)
		}
		t.Messages = append(t.Messages, Message{Role: role, Parts: parts})
	}
	for _, raw := range a.Tools {
		var tool struct {
			Type        string          `json:"type"`
			Name        string          `json:"name"`
			Description string          `json:"description"`
			InputSchema json.RawMessage `json:"input_schema"`
		}
		if json.Unmarshal(raw, &tool) != nil {
			continue
		}
		if tool.Type != "" && tool.Type != "custom" && len(bytesTrim(tool.InputSchema)) == 0 {
			if strings.HasPrefix(tool.Type, "web_search") {
				t.WebSearch = true
			}
			continue
		}
		if tool.Name == "" {
			continue
		}
		t.Tools = append(t.Tools, Tool{Name: tool.Name, Description: tool.Description, Schema: tool.InputSchema})
	}
	return t, nil
}

func anthropicSystem(raw json.RawMessage) string {
	if s, ok := asString(raw); ok {
		return s
	}
	parts, _ := anthropicBlocks(raw)
	return joinBlockText(parts)
}

func anthropicFormat(raw json.RawMessage) *Format {
	var o struct {
		Format *struct {
			Type   string          `json:"type"`
			Schema json.RawMessage `json:"schema"`
		} `json:"format"`
		Effort string `json:"effort"`
	}
	if json.Unmarshal(raw, &o) != nil || o.Format == nil {
		return nil
	}
	if o.Format.Type == "json_schema" && len(bytesTrim(o.Format.Schema)) > 0 {
		return &Format{Type: "json_schema", Name: "response", Schema: o.Format.Schema}
	}
	return nil
}

func anthropicReasoning(thinking, output json.RawMessage) Reasoning {
	var th struct {
		Type   string `json:"type"`
		Budget int    `json:"budget_tokens"`
	}
	_ = json.Unmarshal(thinking, &th)
	var out struct {
		Effort string `json:"effort"`
	}
	_ = json.Unmarshal(output, &out)
	r := Reasoning{}
	if e := normEffort(out.Effort); e != "" {
		r.Effort = e
		if e == "none" {
			r.Off = true
		} else {
			r.On = true
		}
	}
	switch th.Type {
	case "disabled", "between_tools":
		r.Off = true
		r.On = false
	case "enabled":
		r.On = true
		r.Off = false
		if th.Budget > 0 {
			b := th.Budget
			r.Budget = &b
		}
	case "adaptive":
		r.On = true
		r.Off = false
	}
	return r
}

func anthropicChoice(raw json.RawMessage) (string, *bool) {
	if blank(raw) {
		return "", nil
	}
	var o struct {
		Type                   string `json:"type"`
		Name                   string `json:"name"`
		DisableParallelToolUse bool   `json:"disable_parallel_tool_use"`
	}
	if json.Unmarshal(raw, &o) != nil {
		return decodeToolChoice(raw), nil
	}
	var parallel *bool
	if o.DisableParallelToolUse {
		f := false
		parallel = &f
	}
	switch o.Type {
	case "auto", "none":
		return o.Type, parallel
	case "any":
		return "required", parallel
	case "tool":
		if o.Name != "" {
			return "name:" + o.Name, parallel
		}
	}
	return "", parallel
}

func anthropicBlocks(raw json.RawMessage) ([]Part, error) {
	if blank(raw) {
		return nil, nil
	}
	if s, ok := asString(raw); ok {
		if s == "" {
			return nil, nil
		}
		return []Part{{Kind: Text, Text: s}}, nil
	}
	var blocks []json.RawMessage
	if err := json.Unmarshal(raw, &blocks); err != nil {
		return nil, err
	}
	var parts []Part
	searches := map[string]string{}
	for i, raw := range blocks {
		var b struct {
			Type      string          `json:"type"`
			Text      string          `json:"text"`
			Thinking  string          `json:"thinking"`
			Signature string          `json:"signature"`
			ID        string          `json:"id"`
			Name      string          `json:"name"`
			Input     json.RawMessage `json:"input"`
			ToolUseID string          `json:"tool_use_id"`
			IsError   bool            `json:"is_error"`
			Content   json.RawMessage `json:"content"`
			Source    json.RawMessage `json:"source"`
		}
		if err := json.Unmarshal(raw, &b); err != nil {
			return nil, fmt.Errorf("content[%d]: %w", i, err)
		}
		switch b.Type {
		case "text", "":
			if b.Text != "" {
				parts = append(parts, Part{Kind: Text, Text: b.Text})
			}
		case "image":
			p := imageFromAnthropicSource(b.Source)
			p.Kind = Image
			parts = append(parts, p)
		case "document":
			parts = append(parts, anthropicDocument(b.Source))
		case "tool_use":
			parts = append(parts, Part{Kind: ToolCall, ID: anthInID(b.ID), Name: b.Name, Args: argsObject(b.Input)})
		case "tool_result":
			text, images := toolContent(b.Content)
			if text == "" {
				if s, ok := asString(b.Content); ok {
					text = s
				}
			}
			parts = append(parts, Part{Kind: ToolResult, CallID: anthInID(b.ToolUseID), Text: text, IsError: b.IsError, Images: images})
		case "thinking":
			sig := b.Signature
			parts = append(parts, Part{Kind: Thinking, Text: b.Thinking, Signature: sig, SignedBy: signatureBy(sig, "anthropic")})
		case "redacted_thinking":
			parts = append(parts, Part{Kind: Thinking, Sealed: raw, SealedBy: "anthropic"})
		case "server_tool_use":
			if b.Name == "web_search" || strings.HasPrefix(b.Name, "web_search") {
				var in struct {
					Query string `json:"query"`
				}
				_ = json.Unmarshal(b.Input, &in)
				searches[b.ID] = in.Query
			}
		case "web_search_tool_result":
			q := searches[b.ToolUseID]
			p := Part{Kind: Search, Text: q, ID: b.ToolUseID}
			var results []struct {
				URL   string `json:"url"`
				Title string `json:"title"`
			}
			_ = json.Unmarshal(b.Content, &results)
			for _, r := range results {
				p.Hits = append(p.Hits, Hit{URL: r.URL, Title: r.Title})
			}
			parts = append(parts, p)
		}
	}
	return parts, nil
}

func anthropicDocument(raw json.RawMessage) Part {
	var s struct {
		Type      string `json:"type"`
		MediaType string `json:"media_type"`
		Data      string `json:"data"`
		URL       string `json:"url"`
	}
	_ = json.Unmarshal(raw, &s)
	if s.Type == "text" {
		return Part{Kind: Text, Text: s.Data}
	}
	p := Part{Kind: File, MediaType: s.MediaType, Data: s.Data, URL: s.URL}
	if s.Type == "url" {
		p.Data = ""
	}
	return p
}

func encodeAnthropicTurn(t Turn, opt *Options) ([]byte, error) {
	msgs, err := anthropicMessages(t.Messages, opt, true)
	if err != nil {
		return nil, err
	}
	if len(msgs) == 0 {
		return nil, fmt.Errorf("aiconv: anthropic requires a user message")
	}
	requested := t.MaxTokens
	maxTok := requested
	if maxTok <= 0 {
		maxTok = defaultMaxTokens
	}
	out := map[string]any{"model": t.Model, "max_tokens": maxTok, "messages": msgs, "stream": t.Stream}
	if sys := t.systemWithFormat(); sys != "" {
		out["system"] = sys
	}
	putRaw(out, "metadata", t.Native.Anthropic.Metadata)
	putRaw(out, "safeguards", t.Native.Anthropic.Safeguards)
	if len(t.Stop) > 0 {
		out["stop_sequences"] = t.Stop
	}
	think := map[string]any{}
	if t.Reasoning.Off {
		think["type"] = "disabled"
	} else if t.Reasoning.Budget != nil {
		budget := *t.Reasoning.Budget
		if budget < minThinkingBudget {
			budget = minThinkingBudget
		}
		if requested > 0 {
			// A client cap wins. Keep the Anthropic minimum budget; if the cap
			// cannot fit it, raise max_tokens to the minimum useful window.
			if requested < minThinkingBudget+minThinkingBudget {
				maxTok = minThinkingBudget + minThinkingBudget
				budget = minThinkingBudget
			} else if budgetCap := requested - minThinkingBudget; budget > budgetCap {
				budget = budgetCap
			}
		} else if maxTok < budget+4096 {
			maxTok = budget + 4096
		}
		out["max_tokens"] = maxTok
		think["type"] = "enabled"
		think["budget_tokens"] = budget
	} else if t.Reasoning.active() && t.Reasoning.Effort == "" {
		// No model capability table here; adaptive is the least surprising
		// way to keep the "think" request without inventing a budget.
		think["type"] = "adaptive"
	}
	if len(think) > 0 {
		out["thinking"] = think
	}
	thinkingOn := t.Reasoning.active() && !t.Reasoning.Off
	if !thinkingOn && !opt.rejectTemp() {
		if t.Temperature != nil {
			out["temperature"] = *t.Temperature
		}
		if t.TopP != nil {
			out["top_p"] = *t.TopP
		}
	}
	if t.Reasoning.Effort != "" && t.Reasoning.Effort != "none" {
		out["output_config"] = map[string]any{"effort": t.Reasoning.Effort}
	}
	if t.Format != nil && t.Format.Type == "json_schema" && len(bytesTrim(t.Format.Schema)) > 0 {
		cfg, _ := out["output_config"].(map[string]any)
		if cfg == nil {
			cfg = map[string]any{}
		}
		cfg["format"] = map[string]any{"type": "json_schema", "schema": t.Format.Schema}
		out["output_config"] = cfg
	}
	if t.ServiceTier == "priority" || t.ServiceTier == "fast" {
		out["speed"] = "fast"
	}
	tools, stubbed := anthropicTools(t)
	if t.ToolChoice == "none" || stubbed {
		out["tool_choice"] = anthropicChoiceOut("none", t.Parallel)
		if len(tools) > 0 {
			out["tools"] = tools
		}
	} else if len(tools) > 0 {
		out["tools"] = tools
		if c := anthropicChoiceOut(t.ToolChoice, t.Parallel); c != nil {
			out["tool_choice"] = c
		} else if t.Parallel != nil && !*t.Parallel {
			out["tool_choice"] = anthropicChoiceOut("auto", t.Parallel)
		}
	}
	return marshal(out)
}

const (
	defaultMaxTokens    = 16384
	minThinkingBudget   = 1024
	jsonObjectNote      = "Respond with a JSON object."
	stubToolDescription = "Placeholder for a tool call already present in the conversation history."
)

func (t Turn) systemWithFormat() string {
	sys := instructionText(t.Instructions)
	if t.Format != nil && t.Format.Type == "json_object" {
		if sys == "" {
			return jsonObjectNote
		}
		return sys + "\n\n" + jsonObjectNote
	}
	return sys
}

func anthropicChoiceOut(choice string, parallel *bool) any {
	o := map[string]any{}
	switch {
	case choice == "auto" || choice == "":
		if parallel == nil || *parallel {
			return nil
		}
		o["type"] = "auto"
	case choice == "none":
		o["type"] = "none"
	case choice == "required":
		o["type"] = "any"
	default:
		name, ok := strings.CutPrefix(choice, "name:")
		if !ok || name == "" {
			return nil
		}
		o["type"] = "tool"
		o["name"] = name
	}
	if parallel != nil && !*parallel {
		o["disable_parallel_tool_use"] = true
	}
	return o
}

func anthropicTools(t Turn) (out []any, stubbed bool) {
	if len(t.Tools) == 0 {
		// Anthropic rejects a history with tool_use blocks when tools is
		// absent. Stub the names and force tool_choice none.
		for _, name := range callNames(t.Messages) {
			out = append(out, map[string]any{
				"name": name, "description": stubToolDescription,
				"input_schema": json.RawMessage(`{"type":"object","properties":{}}`),
			})
		}
		if len(out) > 0 {
			return out, true
		}
	}
	if t.ToolChoice == "none" {
		return nil, false
	}
	for _, tool := range t.Tools {
		item := map[string]any{"name": tool.Name, "input_schema": objectSchema(tool.Schema)}
		if tool.Description != "" {
			item["description"] = tool.Description
		}
		out = append(out, item)
	}
	if t.WebSearch {
		out = append(out, map[string]any{
			"type": "web_search_20250305", "name": "web_search", "max_uses": 5,
		})
	}
	return out, false
}

// callNames returns unique tool names used by calls in the history, in first
// appearance order.
func callNames(ms []Message) []string {
	seen := map[string]bool{}
	var out []string
	for _, m := range ms {
		for _, p := range m.Parts {
			if p.Kind == ToolCall && p.Name != "" && !seen[p.Name] {
				seen[p.Name] = true
				out = append(out, p.Name)
			}
		}
	}
	return out
}

// anthropicMessages builds Anthropic content blocks. request marks the
// conversation-history direction, where unsigned thinking is dropped unless
// Options.AnthropicReplayThinking is set; replies keep thinking text.
func anthropicMessages(ms []Message, opt *Options, request bool) ([]any, error) {
	var out []map[string]any
	push := func(role string, blocks []any) {
		if len(blocks) == 0 {
			return
		}
		if n := len(out); n > 0 && out[n-1]["role"] == role {
			out[n-1]["content"] = append(out[n-1]["content"].([]any), blocks...)
			return
		}
		out = append(out, map[string]any{"role": role, "content": blocks})
	}
	for _, m := range ms {
		role := m.Role
		if role != "assistant" {
			role = "user"
		}
		var results, rest []any
		for _, p := range m.Parts {
			switch p.Kind {
			case Text:
				if p.Text != "" {
					rest = append(rest, map[string]any{"type": "text", "text": p.Text})
				}
			case Search:
				rest = append(rest, anthropicSearch(p)...)
			case Image:
				rest = append(rest, anthropicImage(p))
			case File:
				if p.Data != "" && (p.MediaType == "application/pdf" || p.MediaType == "") {
					rest = append(rest, map[string]any{"type": "document", "source": map[string]any{
						"type": "base64", "media_type": mediaOr(p.MediaType, "application/pdf"), "data": p.Data,
					}})
					break
				}
				if p.URL != "" {
					rest = append(rest, map[string]any{"type": "document", "source": map[string]any{
						"type": "url", "url": p.URL,
					}})
					break
				}
				note, err := fileNote(p, Anthropic, opt)
				if err != nil {
					return nil, err
				}
				rest = append(rest, map[string]any{"type": "text", "text": note})
			case ToolCall:
				rest = append(rest, map[string]any{
					"type": "tool_use", "id": anthOutID(p.ID), "name": p.Name, "input": argsObject(p.Args),
				})
			case ToolResult:
				if p.CallID == "" {
					// pairToolCalls normally turns this into text. Keep that
					// guarantee here so a random id cannot desync a pair.
					rest = append(rest, map[string]any{"type": "text", "text": orphanToolResult + p.Text})
					break
				}
				var content any = p.Text
				if len(p.Images) > 0 {
					var blocks []any
					if strings.TrimSpace(p.Text) != "" {
						blocks = append(blocks, map[string]any{"type": "text", "text": p.Text})
					}
					for _, im := range p.Images {
						blocks = append(blocks, anthropicImage(im))
					}
					content = blocks
				}
				results = append(results, map[string]any{
					"type": "tool_result", "tool_use_id": anthOutID(p.CallID), "content": content, "is_error": p.IsError,
				})
			case Thinking:
				if p.SealedBy == "anthropic" && len(p.Sealed) > 0 {
					rest = append(rest, p.Sealed)
					break
				}
				sig := p.Signature
				if sig != "" && p.SignedBy != "anthropic" {
					sig = ""
				}
				if request {
					// History needs a signature Anthropic can verify. Unsigned
					// replay is opt-in for endpoints that require it.
					if sig == "" && !opt.replayThinking() {
						break
					}
					block := map[string]any{"type": "thinking", "thinking": p.Text}
					if sig != "" {
						block["signature"] = sig
					}
					rest = append(rest, block)
					break
				}
				if p.Text == "" && sig == "" {
					break
				}
				// The reply direction keeps the visible thinking text; the
				// signature field is part of the schema even when empty.
				rest = append(rest, map[string]any{
					"type": "thinking", "thinking": p.Text, "signature": sig,
				})
			}
		}
		push(role, append(results, rest...))
	}
	anyOut := make([]any, len(out))
	for i, m := range out {
		anyOut[i] = m
	}
	return anyOut, nil
}

// anthropicSearch writes the structured server_tool_use/web_search_tool_result
// pair Anthropic uses for web search.
func anthropicSearch(p Part) []any {
	id := p.ID
	if id == "" {
		id = "srvtoolu_" + newID()
	}
	blocks := []any{
		map[string]any{
			"type": "server_tool_use", "id": id, "name": "web_search",
			"input": map[string]any{"query": p.Text},
		},
	}
	var results []any
	for _, h := range p.Hits {
		r := map[string]any{"type": "web_search_result", "url": h.URL}
		if h.Title != "" {
			r["title"] = h.Title
		}
		results = append(results, r)
	}
	blocks = append(blocks, map[string]any{
		"type": "web_search_tool_result", "tool_use_id": id, "content": results,
	})
	return blocks
}

func anthropicImage(p Part) map[string]any {
	src := map[string]any{"type": "base64", "media_type": mediaOr(p.MediaType, "image/png"), "data": p.Data}
	if p.Data == "" && p.URL != "" {
		src = map[string]any{"type": "url", "url": p.URL}
	}
	return map[string]any{"type": "image", "source": src}
}

func decodeAnthropicReply(body []byte) (Reply, error) {
	var a struct {
		ID               string          `json:"id"`
		Type             string          `json:"type"`
		Model            string          `json:"model"`
		Content          json.RawMessage `json:"content"`
		StopReason       string          `json:"stop_reason"`
		Usage            json.RawMessage `json:"usage"`
		SafeguardResults json.RawMessage `json:"safeguard_results"`
		StopDetails      json.RawMessage `json:"stop_details"`
	}
	if err := json.Unmarshal(body, &a); err != nil {
		return Reply{}, fmt.Errorf("aiconv: invalid anthropic reply: %w", err)
	}
	if a.Type != "" && a.Type != "message" {
		return Reply{}, fmt.Errorf("aiconv: anthropic reply type %q", a.Type)
	}
	parts, err := anthropicBlocks(a.Content)
	if err != nil {
		return Reply{}, err
	}
	return Reply{
		ID: a.ID, Model: a.Model, Parts: parts, Stop: stopFromAnthropic(a.StopReason),
		Usage:            usageFromAnthropic(a.Usage),
		SafeguardResults: a.SafeguardResults,
		StopDetails:      a.StopDetails,
	}, nil
}

func encodeAnthropicReply(r Reply, opt *Options) ([]byte, error) {
	msgs, err := anthropicMessages([]Message{{Role: "assistant", Parts: r.Parts}}, opt, false)
	if err != nil {
		return nil, err
	}
	var content any = []any{}
	if len(msgs) > 0 {
		content = msgs[0].(map[string]any)["content"]
	}
	id := r.ID
	if id == "" {
		id = "msg_" + newID()
	}
	out := map[string]any{
		"id": id, "type": "message", "role": "assistant", "model": r.Model,
		"content": content, "stop_reason": stopToAnthropic(r.Stop), "stop_sequence": nil,
		"usage": r.Usage.anthropic(),
	}
	putRaw(out, "safeguard_results", r.SafeguardResults)
	putRaw(out, "stop_details", r.StopDetails)
	return marshal(out)
}

type anthDecoder struct {
	started    bool
	kind       map[int]string
	fullArgs   map[int]bool
	searchArgs map[int]*strings.Builder
	searchID   map[int]string
	searchQ    map[string]string
}

func (d *anthDecoder) consume(event, data string, emit func(Event) error) error {
	var ev struct {
		Type             string          `json:"type"`
		Index            int             `json:"index"`
		Message          json.RawMessage `json:"message"`
		ContentBlock     json.RawMessage `json:"content_block"`
		Delta            json.RawMessage `json:"delta"`
		Usage            json.RawMessage `json:"usage"`
		Error            json.RawMessage `json:"error"`
		SafeguardResults json.RawMessage `json:"safeguard_results"`
		StopDetails      json.RawMessage `json:"stop_details"`
	}
	if err := json.Unmarshal([]byte(data), &ev); err != nil {
		return fmt.Errorf("aiconv: invalid anthropic event: %w", err)
	}
	typ := ev.Type
	if typ == "" {
		typ = event
	}
	switch typ {
	case "ping":
		return nil
	case "error":
		return emit(eventError(ev.Error))
	case "message_start":
		var m struct {
			ID    string          `json:"id"`
			Model string          `json:"model"`
			Usage json.RawMessage `json:"usage"`
		}
		_ = json.Unmarshal(ev.Message, &m)
		d.started = true
		return emit(Event{Kind: evStart, ID: m.ID, Model: m.Model, Usage: usageFromAnthropic(m.Usage)})
	case "content_block_start":
		if d.kind == nil {
			d.kind = map[int]string{}
		}
		var b struct {
			Type      string          `json:"type"`
			ID        string          `json:"id"`
			Name      string          `json:"name"`
			Text      string          `json:"text"`
			Thinking  string          `json:"thinking"`
			Signature string          `json:"signature"`
			Input     json.RawMessage `json:"input"`
		}
		_ = json.Unmarshal(ev.ContentBlock, &b)
		d.kind[ev.Index] = b.Type
		switch b.Type {
		case "tool_use":
			if err := emit(Event{Kind: evToolStart, Index: ev.Index, HasIndex: true, ID: anthInID(b.ID), Name: b.Name}); err != nil {
				return err
			}
			if !blank(b.Input) && string(bytesTrim(b.Input)) != "{}" {
				if d.fullArgs == nil {
					d.fullArgs = map[int]bool{}
				}
				d.fullArgs[ev.Index] = true
				return emit(Event{Kind: evToolArgs, Index: ev.Index, HasIndex: true, Text: string(bytesTrim(b.Input))})
			}
		case "thinking":
			if err := emit(Event{Kind: evThinkStart}); err != nil {
				return err
			}
			if b.Thinking != "" || b.Signature != "" {
				return emit(Event{Kind: evThink, Text: b.Thinking, Signature: b.Signature, SignedBy: signatureBy(b.Signature, "anthropic")})
			}
		case "redacted_thinking":
			return emit(Event{Kind: evThink, Sealed: ev.ContentBlock, SealedBy: "anthropic"})
		case "text":
			if b.Text != "" {
				return emit(Event{Kind: evText, Text: b.Text})
			}
		case "server_tool_use":
			if d.searchArgs == nil {
				d.searchArgs = map[int]*strings.Builder{}
			}
			d.searchArgs[ev.Index] = &strings.Builder{}
			if d.searchID == nil {
				d.searchID = map[int]string{}
				d.searchQ = map[string]string{}
			}
			d.searchID[ev.Index] = b.ID
			if !blank(b.Input) && string(bytesTrim(b.Input)) != "{}" {
				d.searchArgs[ev.Index].Write(b.Input)
			}
		case "web_search_tool_result":
			var result struct {
				ToolUseID string `json:"tool_use_id"`
				Content   []struct {
					URL   string `json:"url"`
					Title string `json:"title"`
				} `json:"content"`
			}
			_ = json.Unmarshal(ev.ContentBlock, &result)
			evt := Event{Kind: evSearch, Text: d.searchQ[result.ToolUseID]}
			for _, r := range result.Content {
				evt.Hits = append(evt.Hits, Hit{URL: r.URL, Title: r.Title})
			}
			if evt.Text == "" {
				evt.Text = "web search"
			}
			return emit(evt)
		}
	case "content_block_stop":
		if d.kind[ev.Index] == "server_tool_use" && d.searchArgs[ev.Index] != nil {
			var in struct {
				Query string `json:"query"`
			}
			_ = json.Unmarshal([]byte(d.searchArgs[ev.Index].String()), &in)
			if id := d.searchID[ev.Index]; id != "" {
				d.searchQ[id] = in.Query
			}
			delete(d.searchArgs, ev.Index)
		}
		return nil
	case "content_block_delta":
		if d.kind[ev.Index] == "server_tool_use" {
			var delta struct {
				PartialJSON string `json:"partial_json"`
			}
			_ = json.Unmarshal(ev.Delta, &delta)
			if d.searchArgs == nil {
				d.searchArgs = map[int]*strings.Builder{}
			}
			if d.searchArgs[ev.Index] == nil {
				d.searchArgs[ev.Index] = &strings.Builder{}
			}
			d.searchArgs[ev.Index].WriteString(delta.PartialJSON)
			return nil
		}
		var delta struct {
			Type        string `json:"type"`
			Text        string `json:"text"`
			Thinking    string `json:"thinking"`
			Signature   string `json:"signature"`
			PartialJSON string `json:"partial_json"`
			Estimated   *int   `json:"estimated_tokens"`
		}
		_ = json.Unmarshal(ev.Delta, &delta)
		switch delta.Type {
		case "text_delta":
			return emit(Event{Kind: evText, Text: delta.Text})
		case "thinking_delta":
			return emit(Event{Kind: evThink, Text: delta.Thinking, Estimated: delta.Estimated})
		case "signature_delta":
			return emit(Event{Kind: evThink, Signature: delta.Signature, SignedBy: signatureBy(delta.Signature, "anthropic")})
		case "input_json_delta":
			if d.fullArgs[ev.Index] {
				return nil
			}
			return emit(Event{Kind: evToolArgs, Index: ev.Index, HasIndex: true, Text: delta.PartialJSON})
		}
	case "message_delta":
		var delta struct {
			StopReason       string          `json:"stop_reason"`
			StopDetails      json.RawMessage `json:"stop_details"`
			SafeguardResults json.RawMessage `json:"safeguard_results"`
		}
		_ = json.Unmarshal(ev.Delta, &delta)
		if !blank(ev.Usage) {
			if err := emit(Event{Kind: evUsage, Usage: usageFromAnthropic(ev.Usage)}); err != nil {
				return err
			}
		}
		if delta.StopReason != "" {
			stop := Event{Kind: evStop, Stop: stopFromAnthropic(delta.StopReason)}
			stop.SafeguardResults = firstRaw(ev.SafeguardResults, delta.SafeguardResults)
			stop.StopDetails = firstRaw(ev.StopDetails, delta.StopDetails)
			return emit(stop)
		}
	}
	return nil
}

type anthEncoder struct {
	w       *sseW
	opt     *Options
	id      string
	model   string
	started bool
	closed  bool
	index   int
	open    string
	toolArg bool
	usage   Usage
	stop    string
	guard   json.RawMessage
	details json.RawMessage
}

func newAnthropicEncoder(w *sseW, opt *Options) *anthEncoder {
	return &anthEncoder{w: w, opt: opt, index: -1}
}

func (e *anthEncoder) emit(ev Event) error {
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
		if err := e.openBlock("text", nil); err != nil {
			return err
		}
		return e.event("content_block_delta", map[string]any{
			"type": "content_block_delta", "index": e.index,
			"delta": map[string]any{"type": "text_delta", "text": ev.Text},
		})
	case evThinkStart:
		return e.openBlock("thinking", nil)
	case evThink:
		if len(ev.Sealed) > 0 {
			if ev.SealedBy != "anthropic" {
				return nil
			}
			if err := e.closeBlock(); err != nil {
				return err
			}
			e.index++
			return e.event("content_block_start", map[string]any{
				"type": "content_block_start", "index": e.index, "content_block": ev.Sealed,
			})
		}
		hasSig := ev.Signature != "" && ev.SignedBy == "anthropic"
		if ev.Text == "" && !hasSig {
			if ev.Estimated == nil {
				return nil
			}
			if err := e.openBlock("thinking", nil); err != nil {
				return err
			}
			return e.event("content_block_delta", map[string]any{
				"type": "content_block_delta", "index": e.index,
				"delta": map[string]any{"type": "thinking_delta", "thinking": "", "estimated_tokens": *ev.Estimated},
			})
		}
		if err := e.openBlock("thinking", nil); err != nil {
			return err
		}
		if ev.Text != "" {
			if err := e.event("content_block_delta", map[string]any{
				"type": "content_block_delta", "index": e.index,
				"delta": map[string]any{"type": "thinking_delta", "thinking": ev.Text},
			}); err != nil {
				return err
			}
		}
		if ev.Signature != "" && ev.SignedBy == "anthropic" {
			return e.event("content_block_delta", map[string]any{
				"type": "content_block_delta", "index": e.index,
				"delta": map[string]any{"type": "signature_delta", "signature": ev.Signature},
			})
		}
	case evToolStart:
		return e.openBlock("tool_use", map[string]any{"type": "tool_use", "id": anthOutID(ev.ID), "name": ev.Name, "input": map[string]any{}})
	case evToolArgs:
		if ev.Text == "" {
			return nil
		}
		if e.open != "tool_use" {
			if err := e.openBlock("tool_use", map[string]any{"type": "tool_use", "id": anthOutID(ev.ID), "name": ev.Name, "input": map[string]any{}}); err != nil {
				return err
			}
		}
		e.toolArg = true
		return e.event("content_block_delta", map[string]any{
			"type": "content_block_delta", "index": e.index,
			"delta": map[string]any{"type": "input_json_delta", "partial_json": ev.Text},
		})
	case evImage:
		block := anthropicImage(Part{MediaType: ev.MediaType, Data: ev.Text, URL: ev.URL})
		return e.openBlock("image", block)
	case evSearch:
		return e.search(ev)
	case evUsage:
		e.usage.merge(ev.Usage)
	case evStop:
		e.stop = ev.Stop
		e.guard = ev.SafeguardResults
		e.details = ev.StopDetails
		return e.close()
	case evError:
		e.closed = true
		errObj := map[string]any{"type": "api_error", "message": ev.Text}
		if ev.Code != "" {
			errObj["type"] = ev.Code
		}
		if ev.Status > 0 {
			errObj["code"] = ev.Status
		}
		return e.event("error", map[string]any{"type": "error", "error": errObj})
	}
	return nil
}

func (e *anthEncoder) openBlock(kind string, block map[string]any) error {
	if e.open == kind && kind == "text" {
		return nil
	}
	if e.open == kind && kind == "thinking" && block == nil {
		return nil
	}
	if err := e.closeBlock(); err != nil {
		return err
	}
	if err := e.ensure(); err != nil {
		return err
	}
	e.index++
	e.open = kind
	e.toolArg = false
	if block == nil {
		switch kind {
		case "text":
			block = map[string]any{"type": "text", "text": ""}
		case "thinking":
			// The schema requires both fields at block start even when the
			// signature arrives later via signature_delta.
			block = map[string]any{"type": "thinking", "thinking": "", "signature": ""}
		}
	}
	return e.event("content_block_start", map[string]any{"type": "content_block_start", "index": e.index, "content_block": block})
}

// search writes the structured server_tool_use + web_search_tool_result pair.
func (e *anthEncoder) search(ev Event) error {
	if err := e.closeBlock(); err != nil {
		return err
	}
	if err := e.ensure(); err != nil {
		return err
	}
	id := "srvtoolu_" + newID()
	e.index++
	if err := e.event("content_block_start", map[string]any{
		"type": "content_block_start", "index": e.index, "content_block": map[string]any{
			"type": "server_tool_use", "id": id, "name": "web_search",
			"input": map[string]any{"query": ev.Text},
		},
	}); err != nil {
		return err
	}
	if err := e.event("content_block_stop", map[string]any{"type": "content_block_stop", "index": e.index}); err != nil {
		return err
	}
	var results []any
	for _, h := range ev.Hits {
		r := map[string]any{"type": "web_search_result", "url": h.URL}
		if h.Title != "" {
			r["title"] = h.Title
		}
		results = append(results, r)
	}
	e.index++
	if err := e.event("content_block_start", map[string]any{
		"type": "content_block_start", "index": e.index, "content_block": map[string]any{
			"type": "web_search_tool_result", "tool_use_id": id, "content": results,
		},
	}); err != nil {
		return err
	}
	return e.event("content_block_stop", map[string]any{"type": "content_block_stop", "index": e.index})
}

func (e *anthEncoder) closeBlock() error {
	if e.open == "" {
		return nil
	}
	if e.open == "tool_use" && !e.toolArg {
		if err := e.event("content_block_delta", map[string]any{
			"type": "content_block_delta", "index": e.index,
			"delta": map[string]any{"type": "input_json_delta", "partial_json": "{}"},
		}); err != nil {
			return err
		}
	}
	e.open = ""
	e.toolArg = false
	return e.event("content_block_stop", map[string]any{"type": "content_block_stop", "index": e.index})
}

func (e *anthEncoder) ensure() error {
	if e.started {
		return nil
	}
	e.started = true
	if e.id == "" {
		e.id = "msg_" + newID()
	}
	e.model = e.opt.model(e.model)
	return e.w.send("message_start", map[string]any{
		"type": "message_start",
		"message": map[string]any{
			"id": e.id, "type": "message", "role": "assistant", "model": e.model, "content": []any{},
			"stop_reason": nil, "usage": e.usage.anthropic(),
		},
	})
}

func (e *anthEncoder) event(name string, v any) error {
	if name != "message_start" && name != "error" {
		if err := e.ensure(); err != nil {
			return err
		}
	}
	return e.w.send(name, v)
}

func (e *anthEncoder) close() error {
	if e.closed {
		return nil
	}
	if err := e.ensure(); err != nil {
		return err
	}
	if err := e.closeBlock(); err != nil {
		return err
	}
	e.closed = true
	if e.stop == "" {
		e.stop = "stop"
	}
	delta := map[string]any{"stop_reason": stopToAnthropic(e.stop), "stop_sequence": nil}
	putRaw(delta, "safeguard_results", e.guard)
	putRaw(delta, "stop_details", e.details)
	if err := e.w.send("message_delta", map[string]any{
		"type":  "message_delta",
		"delta": delta,
		"usage": e.usage.anthropic(),
	}); err != nil {
		return err
	}
	return e.w.send("message_stop", map[string]any{"type": "message_stop"})
}

func (e *anthEncoder) finish() error { return e.close() }
