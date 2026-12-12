package aiconv

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

func geminiCamel(body []byte) []byte {
	if !bytes.Contains(body, []byte("_")) {
		return body
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var v any
	if dec.Decode(&v) != nil {
		return body
	}
	changed := false
	v = camelKeys(v, &changed)
	if !changed {
		return body
	}
	out, err := json.Marshal(v)
	if err != nil {
		return body
	}
	return out
}

var geminiOwn = map[string]bool{
	"args": true, "response": true, "parameters": true, "parametersJsonSchema": true,
	"responseSchema": true, "responseJsonSchema": true,
}

func camelKeys(v any, changed *bool) any {
	switch t := v.(type) {
	case []any:
		for i := range t {
			t[i] = camelKeys(t[i], changed)
		}
	case map[string]any:
		for k, val := range t {
			nk := snakeToCamel(k)
			if !geminiOwn[nk] {
				val = camelKeys(val, changed)
			}
			if nk == k {
				t[k] = val
				continue
			}
			*changed = true
			delete(t, k)
			if _, both := t[nk]; !both {
				t[nk] = val
			}
		}
	}
	return v
}

func geminiWireName(name string) string {
	if name == "" {
		return name
	}
	switch name[0] {
	case '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', '-', '.', ':':
		return "_x_" + name
	}
	return name
}

func geminiIRName(name string) string {
	if s, ok := strings.CutPrefix(name, "_x_"); ok {
		return s
	}
	return name
}

// effortOfBudget maps Gemini's numeric thinking budget to an IR effort. The
// design docs do not publish thresholds; these follow the guide and are the
// single place to align with magpie.
func effortOfBudget(b int) string {
	switch {
	case b <= 1024:
		return "low"
	case b <= 8192:
		return "medium"
	case b <= 32768:
		return "high"
	case b <= 65536:
		return "xhigh"
	default:
		return "max"
	}
}

// geminiSchema converts a Gemini-style parameters object into JSON Schema:
// types are lowercase, nullable becomes x-nullable, and propertyOrdering and
// example are removed.
func geminiSchema(raw json.RawMessage) json.RawMessage {
	raw = bytesTrim(raw)
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return raw
	}
	b, err := json.Marshal(geminiSchemaValue(v))
	if err != nil {
		return raw
	}
	return b
}

func geminiSchemaValue(v any) any {
	switch t := v.(type) {
	case []any:
		for i := range t {
			t[i] = geminiSchemaValue(t[i])
		}
		return t
	case map[string]any:
		if typ, ok := t["type"].(string); ok {
			t["type"] = strings.ToLower(typ)
		}
		if n, ok := t["nullable"].(bool); ok && n {
			t["x-nullable"] = true
		}
		delete(t, "nullable")
		delete(t, "propertyOrdering")
		delete(t, "example")
		if props, ok := t["properties"].(map[string]any); ok {
			for k, val := range props {
				props[k] = geminiSchemaValue(val)
			}
		}
		for _, k := range []string{"items", "additionalProperties", "not", "if", "then", "else"} {
			if val, ok := t[k]; ok {
				t[k] = geminiSchemaValue(val)
			}
		}
		for _, k := range []string{"anyOf", "allOf", "oneOf", "prefixItems"} {
			if arr, ok := t[k].([]any); ok {
				for i := range arr {
					arr[i] = geminiSchemaValue(arr[i])
				}
			}
		}
		return t
	default:
		return v
	}
}

func snakeToCamel(s string) string {
	parts := strings.Split(s, "_")
	for i := 1; i < len(parts); i++ {
		if p := parts[i]; p != "" {
			parts[i] = strings.ToUpper(p[:1]) + p[1:]
		}
	}
	return strings.Join(parts, "")
}

var geminiBuilt = map[string]bool{
	"maxOutputTokens": true, "temperature": true, "topP": true, "topK": true,
	"stopSequences": true, "responseMimeType": true, "responseSchema": true,
	"responseJsonSchema": true, "thinkingConfig": true, "imageConfig": true,
	"candidateCount": true, "seed": true, "frequencyPenalty": true, "presencePenalty": true,
}

func decodeGeminiTurn(body []byte) (Turn, error) {
	body = geminiCamel(body)
	var g struct {
		Model             string            `json:"model"`
		Stream            bool              `json:"stream"`
		Contents          []geminiContent   `json:"contents"`
		SystemInstruction json.RawMessage   `json:"systemInstruction"`
		Tools             []json.RawMessage `json:"tools"`
		ToolConfig        json.RawMessage   `json:"toolConfig"`
		GenerationConfig  json.RawMessage   `json:"generationConfig"`
	}
	if err := json.Unmarshal(body, &g); err != nil {
		return Turn{}, fmt.Errorf("aiconv: invalid gemini request: %w", err)
	}
	if len(g.Contents) == 0 {
		return Turn{}, fmt.Errorf("aiconv: gemini request has no contents")
	}
	t := Turn{Model: g.Model, Stream: g.Stream}
	if sys := geminiPlain(g.SystemInstruction); sys != "" {
		t.Instructions = []Instruction{{Role: "system", Text: sys}}
	}
	calls := newGeminiCalls()
	for i, c := range g.Contents {
		role := "user"
		if c.Role == "model" || c.Role == "assistant" {
			role = "assistant"
		} else if c.Role != "" && c.Role != "user" {
			return Turn{}, fmt.Errorf("aiconv: contents[%d]: unknown role %q", i, c.Role)
		}
		parts := c.partsWith(calls, i)
		results, rest := splitToolResults(parts)
		// Gemini may put functionResponse under a model turn; results always
		// belong on the user side.
		if len(results) > 0 {
			t.Messages = append(t.Messages, Message{Role: "user", Parts: results})
		}
		if len(rest) > 0 {
			t.Messages = append(t.Messages, Message{Role: role, Parts: rest})
		}
	}
	t.readGeminiTools(g.Tools)
	t.applyGeminiToolConfig(g.ToolConfig)
	t.readGeminiConfig(g.GenerationConfig)
	return t, nil
}

func splitToolResults(parts []Part) (results, rest []Part) {
	for _, p := range parts {
		if p.Kind == ToolResult {
			results = append(results, p)
		} else {
			rest = append(rest, p)
		}
	}
	return results, rest
}

// geminiCalls matches functionResponse entries without an id to the earliest
// unanswered call with the same name, then to the last call of that name.
type geminiCalls struct {
	queues map[string][]string
	last   map[string]string
}

func newGeminiCalls() *geminiCalls {
	return &geminiCalls{queues: map[string][]string{}, last: map[string]string{}}
}

func (g *geminiCalls) call(id, name string) string {
	if id == "" {
		id = "call_" + newID()
	}
	g.queues[name] = append(g.queues[name], id)
	g.last[name] = id
	return id
}

func (g *geminiCalls) result(id, name string) string {
	if id != "" {
		q := g.queues[name]
		for i, v := range q {
			if v == id {
				g.queues[name] = append(q[:i], q[i+1:]...)
				break
			}
		}
		return id
	}
	if q := g.queues[name]; len(q) > 0 {
		id = q[0]
		g.queues[name] = q[1:]
		return id
	}
	return g.last[name]
}

type geminiContent struct {
	Role  string       `json:"role"`
	Parts []geminiPart `json:"parts"`
}

type geminiPart struct {
	Text             string `json:"text"`
	Thought          bool   `json:"thought"`
	ThoughtSignature string `json:"thoughtSignature"`
	InlineData       *struct {
		MimeType string `json:"mimeType"`
		Data     string `json:"data"`
	} `json:"inlineData"`
	FileData *struct {
		MimeType string `json:"mimeType"`
		FileURI  string `json:"fileUri"`
	} `json:"fileData"`
	FunctionCall *struct {
		ID   string          `json:"id"`
		Name string          `json:"name"`
		Args json.RawMessage `json:"args"`
	} `json:"functionCall"`
	ExecutableCode *struct {
		Language string `json:"language"`
		Code     string `json:"code"`
	} `json:"executableCode"`
	CodeExecutionResult *struct {
		Outcome string `json:"outcome"`
		Output  string `json:"output"`
	} `json:"codeExecutionResult"`
	FunctionResponse *struct {
		ID       string          `json:"id"`
		Name     string          `json:"name"`
		Response json.RawMessage `json:"response"`
		Parts    []geminiPart    `json:"parts"`
	} `json:"functionResponse"`
}

func (c geminiContent) parts() []Part {
	return c.partsWith(newGeminiCalls(), 0)
}

func (c geminiContent) partsWith(calls *geminiCalls, msg int) []Part {
	var out []Part
	for _, p := range c.Parts {
		switch {
		case p.FunctionCall != nil:
			name := geminiIRName(strings.TrimPrefix(p.FunctionCall.Name, "default_api:"))
			id := calls.call(p.FunctionCall.ID, name)
			sig := p.ThoughtSignature
			out = append(out, Part{
				Kind: ToolCall, ID: id, Name: name,
				Args: argsObject(p.FunctionCall.Args), Signature: sig, SignedBy: signatureBy(sig, "gemini"),
			})
		case p.ExecutableCode != nil:
			lang := strings.ToLower(p.ExecutableCode.Language)
			if lang == "language_unspecified" {
				lang = ""
			}
			out = append(out, Part{Kind: Text, Text: "```" + lang + "\n" + p.ExecutableCode.Code + "\n```"})
		case p.CodeExecutionResult != nil:
			out = append(out, Part{Kind: Text, Text: "```\n" + p.CodeExecutionResult.Output + "\n```"})
		case p.FunctionResponse != nil:
			name := geminiIRName(strings.TrimPrefix(p.FunctionResponse.Name, "default_api:"))
			result := Part{
				Kind: ToolResult, CallID: calls.result(p.FunctionResponse.ID, name), Name: name,
				Text:    geminiResponseText(p.FunctionResponse.Response),
				IsError: geminiResponseError(p.FunctionResponse.Response),
			}
			var files []Part
			for _, rp := range p.FunctionResponse.Parts {
				parts := geminiContent{Parts: []geminiPart{rp}}.partsWith(calls, msg)
				for _, got := range parts {
					if got.Kind == Image {
						result.Images = append(result.Images, got)
					} else {
						files = append(files, got)
					}
				}
			}
			out = append(out, result)
			out = append(out, files...)
		case p.InlineData != nil:
			kind := File
			if strings.HasPrefix(p.InlineData.MimeType, "image/") || p.InlineData.MimeType == "" {
				kind = Image
			}
			sig := p.ThoughtSignature
			out = append(out, Part{Kind: kind, MediaType: p.InlineData.MimeType, Data: p.InlineData.Data, Signature: sig, SignedBy: signatureBy(sig, "gemini")})
		case p.FileData != nil:
			kind := File
			if strings.HasPrefix(p.FileData.MimeType, "image/") {
				kind = Image
			}
			out = append(out, Part{Kind: kind, MediaType: p.FileData.MimeType, URL: p.FileData.FileURI})
		case p.Thought:
			sig := p.ThoughtSignature
			out = append(out, Part{Kind: Thinking, Text: p.Text, Signature: sig, SignedBy: signatureBy(sig, "gemini")})
		default:
			if p.Text != "" || p.ThoughtSignature != "" {
				sig := p.ThoughtSignature
				out = append(out, Part{Kind: Text, Text: p.Text, Signature: sig, SignedBy: signatureBy(sig, "gemini")})
			}
		}
	}
	return out
}

func geminiResponseText(raw json.RawMessage) string {
	if s, ok := asString(raw); ok {
		return s
	}
	var o map[string]any
	if json.Unmarshal(raw, &o) != nil {
		return string(raw)
	}
	for _, k := range []string{"output", "result", "content", "error"} {
		if s, ok := o[k].(string); ok {
			return s
		}
	}
	b, _ := json.Marshal(o)
	return string(b)
}

func geminiResponseError(raw json.RawMessage) bool {
	var o struct {
		Error any `json:"error"`
	}
	_ = json.Unmarshal(raw, &o)
	return o.Error != nil
}

func geminiPlain(raw json.RawMessage) string {
	if s, ok := asString(raw); ok {
		return s
	}
	var c geminiContent
	if json.Unmarshal(raw, &c) == nil {
		return joinBlockText(c.parts())
	}
	return ""
}

func (t *Turn) readGeminiTools(raws []json.RawMessage) {
	for _, raw := range raws {
		var tool struct {
			FunctionDeclarations []struct {
				Name                 string          `json:"name"`
				Description          string          `json:"description"`
				Parameters           json.RawMessage `json:"parameters"`
				ParametersJSONSchema json.RawMessage `json:"parametersJsonSchema"`
			} `json:"functionDeclarations"`
		}
		_ = json.Unmarshal(raw, &tool)
		if len(tool.FunctionDeclarations) > 0 {
			for _, d := range tool.FunctionDeclarations {
				schema := d.ParametersJSONSchema
				if len(bytesTrim(schema)) == 0 {
					schema = geminiSchema(d.Parameters)
				}
				t.Tools = append(t.Tools, Tool{Name: geminiIRName(d.Name), Description: d.Description, Schema: schema})
			}
			continue
		}
		var obj map[string]json.RawMessage
		if json.Unmarshal(raw, &obj) != nil {
			continue
		}
		if _, ok := obj["googleSearch"]; ok {
			t.WebSearch = true
			continue
		}
		t.Native.Gemini.Tools = append(t.Native.Gemini.Tools, raw)
	}
}

func (t *Turn) applyGeminiToolConfig(raw json.RawMessage) {
	var cfg struct {
		FunctionCallingConfig *struct {
			Mode    string   `json:"mode"`
			Allowed []string `json:"allowedFunctionNames"`
		} `json:"functionCallingConfig"`
	}
	if json.Unmarshal(raw, &cfg) != nil || cfg.FunctionCallingConfig == nil {
		return
	}
	fc := cfg.FunctionCallingConfig
	mode := strings.ToUpper(fc.Mode)
	if (mode == "ANY" || mode == "VALIDATED") && len(fc.Allowed) > 0 {
		allowed := map[string]bool{}
		for _, n := range fc.Allowed {
			allowed[geminiIRName(n)] = true
		}
		kept := t.Tools[:0]
		for _, tool := range t.Tools {
			if allowed[geminiIRName(geminiWireName(tool.Name))] {
				kept = append(kept, tool)
			}
		}
		t.Tools = kept
	}
	switch mode {
	case "NONE":
		t.ToolChoice = "none"
	case "ANY":
		if len(t.Tools) == 1 && len(fc.Allowed) == 1 &&
			geminiIRName(geminiWireName(t.Tools[0].Name)) == geminiIRName(fc.Allowed[0]) {
			t.ToolChoice = "name:" + t.Tools[0].Name
		} else {
			t.ToolChoice = "required"
		}
	case "VALIDATED":
		// VALIDATED only narrows the declarations; the model still chooses.
		t.ToolChoice = "auto"
	case "AUTO":
		t.ToolChoice = "auto"
	}
}

func (t *Turn) readGeminiConfig(raw json.RawMessage) {
	if blank(raw) {
		return
	}
	var cfg struct {
		MaxOutputTokens    int             `json:"maxOutputTokens"`
		Temperature        *float64        `json:"temperature"`
		TopP               *float64        `json:"topP"`
		TopK               *int            `json:"topK"`
		StopSequences      []string        `json:"stopSequences"`
		ResponseMimeType   string          `json:"responseMimeType"`
		ResponseSchema     json.RawMessage `json:"responseSchema"`
		ResponseJSONSchema json.RawMessage `json:"responseJsonSchema"`
		Seed               *int            `json:"seed"`
		FrequencyPenalty   *float64        `json:"frequencyPenalty"`
		PresencePenalty    *float64        `json:"presencePenalty"`
		ThinkingConfig     *struct {
			ThinkingBudget  *int   `json:"thinkingBudget"`
			ThinkingLevel   string `json:"thinkingLevel"`
			IncludeThoughts bool   `json:"includeThoughts"`
		} `json:"thinkingConfig"`
		ImageConfig json.RawMessage `json:"imageConfig"`
	}
	if json.Unmarshal(raw, &cfg) != nil {
		return
	}
	t.MaxTokens = cfg.MaxOutputTokens
	t.Temperature, t.TopP, t.TopK = cfg.Temperature, cfg.TopP, cfg.TopK
	t.Stop, t.Seed = cfg.StopSequences, cfg.Seed
	t.FrequencyPenalty, t.PresencePenalty = cfg.FrequencyPenalty, cfg.PresencePenalty
	t.Native.Gemini.ImageConfig = cfg.ImageConfig
	schema := cfg.ResponseJSONSchema
	if len(bytesTrim(schema)) == 0 {
		schema = geminiSchema(cfg.ResponseSchema)
	}
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(cfg.ResponseMimeType)), "application/json") {
		if len(bytesTrim(schema)) > 0 {
			t.Format = &Format{Type: "json_schema", Name: "response", Schema: schema}
		} else {
			t.Format = &Format{Type: "json_object"}
		}
	}
	if th := cfg.ThinkingConfig; th != nil {
		if e := normEffort(th.ThinkingLevel); e != "" {
			t.Reasoning.Effort = e
			t.Reasoning.On = e != "none"
			if e == "none" {
				t.Reasoning.Off = true
			}
		} else if th.ThinkingBudget != nil {
			switch b := *th.ThinkingBudget; {
			case b == 0:
				t.Reasoning.Off = true
				t.Reasoning.On = false
			case b == -1:
				t.Reasoning.On = true
				t.Reasoning.Effort = "medium"
			case b > 0:
				t.Reasoning.On = true
				t.Reasoning.Effort = effortOfBudget(b)
			}
		} else if th.IncludeThoughts {
			t.Reasoning.On = true
		}
	}
	obj, err := rawObject(raw)
	if err != nil {
		return
	}
	for k, v := range obj {
		if geminiBuilt[k] || blank(v) {
			continue
		}
		if t.Native.Gemini.GenConfig == nil {
			t.Native.Gemini.GenConfig = map[string]json.RawMessage{}
		}
		t.Native.Gemini.GenConfig[k] = v
	}
}

func encodeGeminiTurn(t Turn, opt *Options) ([]byte, error) {
	var contents []any
	for _, m := range geminiTurns(nameResults(t.Messages)) {
		parts, err := geminiParts(m.Parts, opt, true)
		if err != nil {
			return nil, err
		}
		if len(parts) == 0 {
			continue
		}
		role := "user"
		if m.Role == "assistant" {
			role = "model"
		}
		contents = append(contents, map[string]any{"role": role, "parts": parts})
	}
	if len(contents) == 0 {
		return nil, fmt.Errorf("aiconv: gemini requires contents")
	}
	out := map[string]any{"contents": contents}
	if t.Model != "" {
		out["model"] = t.Model
	}
	if sys := instructionText(t.Instructions); sys != "" {
		out["systemInstruction"] = map[string]any{"parts": []any{map[string]any{"text": sys}}}
	}
	if gen := geminiConfig(t, opt); len(gen) > 0 {
		out["generationConfig"] = gen
	}
	var tools []any
	if decls := geminiDecls(t); len(decls) > 0 {
		tools = append(tools, map[string]any{"functionDeclarations": decls})
	}
	if t.WebSearch {
		// tool_choice none only suppresses ordinary function declarations;
		// Google's own tools still belong in the request.
		tools = append(tools, map[string]any{"googleSearch": map[string]any{}})
	}
	for _, raw := range t.Native.Gemini.Tools {
		tools = append(tools, raw)
	}
	if len(tools) > 0 {
		out["tools"] = tools
	}
	if cfg := geminiToolConfig(t.ToolChoice); cfg != nil {
		out["toolConfig"] = cfg
	}
	return marshal(out)
}

func nameResults(ms []Message) []Message {
	ms = mergeRoles(ms)
	names := map[string]string{}
	for i, m := range ms {
		for j, p := range m.Parts {
			if p.Kind == ToolCall && p.ID != "" {
				names[p.ID] = p.Name
			}
			if p.Kind == ToolResult && p.Name == "" {
				if n := names[p.CallID]; n != "" {
					ms[i].Parts[j].Name = n
				} else {
					ms[i].Parts[j].Name = "tool"
				}
			}
		}
	}
	return ms
}

const (
	geminiContinue = "[Continuing from previous AI thoughts...]"
	geminiLastAsk  = "Please continue."
)

// geminiTurns puts function responses before user text, splits a mixed user
// turn in two, and keeps the history from starting or ending with a model turn.
func geminiTurns(ms []Message) []Message {
	ms = mergeRoles(ms)
	var out []Message
	for _, m := range ms {
		if m.Role == "assistant" {
			out = append(out, m)
			continue
		}
		results, rest := splitToolResults(m.Parts)
		if len(results) > 0 {
			out = append(out, Message{Role: "user", Parts: results})
		}
		if len(rest) > 0 {
			out = append(out, Message{Role: "user", Parts: rest})
		}
	}
	if len(out) > 0 && out[0].Role == "assistant" {
		out = append([]Message{{Role: "user", Parts: []Part{{Kind: Text, Text: geminiContinue}}}}, out...)
	}
	if len(out) > 0 && out[len(out)-1].Role == "assistant" {
		out = append(out, Message{Role: "user", Parts: []Part{{Kind: Text, Text: geminiLastAsk}}})
	}
	return out
}

func mergeRoles(ms []Message) []Message {
	var out []Message
	for _, m := range ms {
		role := m.Role
		if role != "assistant" {
			role = "user"
		}
		if n := len(out); n > 0 && out[n-1].Role == role {
			out[n-1].Parts = append(out[n-1].Parts, m.Parts...)
			continue
		}
		out = append(out, Message{Role: role, Parts: cloneParts(m.Parts)})
	}
	return out
}

func geminiParts(parts []Part, opt *Options, request bool) ([]any, error) {
	var out []any
	signatureSent := false
	for _, p := range parts {
		switch p.Kind {
		case Text:
			if p.Text == "" && p.Signature == "" {
				continue
			}
			part := map[string]any{"text": p.Text}
			if p.Signature != "" && p.SignedBy == "gemini" {
				part["thoughtSignature"] = p.Signature
			}
			out = append(out, part)
		case Thinking:
			if request {
				// Thinking belongs to the model that signed it; Google rejects
				// another model's thinking on the way up.
				continue
			}
			if p.Text == "" {
				continue
			}
			// Reply direction: clients should see the thinking text. The
			// signature is not part of a Thinking part's wire shape here.
			out = append(out, map[string]any{"text": p.Text, "thought": true})
		case Search:
			// Grounding metadata is written on the candidate by the reply
			// encoders; it is not a part.
			continue
		case Image:
			out = append(out, geminiMedia(p, true))
		case File:
			if p.Data != "" || p.URL != "" {
				out = append(out, geminiMedia(p, false))
				break
			}
			note, err := fileNote(p, Gemini, opt)
			if err != nil {
				return nil, err
			}
			out = append(out, map[string]any{"text": note})
		case ToolCall:
			call := map[string]any{"name": geminiWireName(p.Name), "args": argsObject(p.Args)}
			if p.ID != "" {
				call["id"] = p.ID
			}
			part := map[string]any{"functionCall": call}
			if p.Signature != "" && p.SignedBy == "gemini" && !signatureSent {
				// Only the first call in one signed step keeps the signature.
				part["thoughtSignature"] = p.Signature
				signatureSent = true
			}
			out = append(out, part)
		case ToolResult:
			resp := map[string]any{}
			if p.IsError {
				resp["error"] = p.Text
			} else {
				resp["output"] = p.Text
			}
			fr := map[string]any{"name": geminiWireName(p.Name), "response": resp}
			if p.CallID != "" {
				fr["id"] = p.CallID
			}
			part := map[string]any{"functionResponse": fr}
			out = append(out, part)
			for _, im := range p.Images {
				out = append(out, geminiMedia(im, true))
			}
		}
	}
	return out, nil
}

func geminiMedia(p Part, image bool) map[string]any {
	mt := p.MediaType
	if mt == "" && image {
		mt = "image/png"
	}
	if p.Data != "" {
		return map[string]any{"inlineData": map[string]any{"mimeType": mt, "data": p.Data}}
	}
	return map[string]any{"fileData": map[string]any{"mimeType": mt, "fileUri": p.URL}}
}

func geminiDecls(t Turn) []any {
	if t.ToolChoice == "none" {
		return nil
	}
	var out []any
	for _, tool := range t.Tools {
		d := map[string]any{"name": geminiWireName(tool.Name)}
		if tool.Description != "" {
			d["description"] = tool.Description
		}
		d["parametersJsonSchema"] = objectSchema(tool.Schema)
		out = append(out, d)
	}
	return out
}

func geminiToolConfig(choice string) any {
	switch choice {
	case "", "auto":
		return nil
	case "none":
		return map[string]any{"functionCallingConfig": map[string]any{"mode": "NONE"}}
	case "required":
		return map[string]any{"functionCallingConfig": map[string]any{"mode": "ANY"}}
	}
	name, ok := strings.CutPrefix(choice, "name:")
	if !ok || name == "" {
		return nil
	}
	return map[string]any{"functionCallingConfig": map[string]any{"mode": "ANY", "allowedFunctionNames": []string{geminiWireName(name)}}}
}

func geminiConfig(t Turn, opt *Options) map[string]any {
	gen := map[string]any{}
	for k, v := range t.Native.Gemini.GenConfig {
		gen[k] = v
	}
	if t.MaxTokens > 0 {
		gen["maxOutputTokens"] = t.MaxTokens
	}
	if !opt.rejectTemp() {
		if t.Temperature != nil {
			gen["temperature"] = *t.Temperature
		}
		if t.TopP != nil {
			gen["topP"] = *t.TopP
		}
	}
	if t.TopK != nil {
		gen["topK"] = *t.TopK
	}
	if len(t.Stop) > 0 {
		gen["stopSequences"] = t.Stop
	}
	if t.Seed != nil {
		gen["seed"] = *t.Seed
	}
	if t.FrequencyPenalty != nil {
		gen["frequencyPenalty"] = *t.FrequencyPenalty
	}
	if t.PresencePenalty != nil {
		gen["presencePenalty"] = *t.PresencePenalty
	}
	if t.Format != nil {
		switch t.Format.Type {
		case "json_object":
			gen["responseMimeType"] = "application/json"
		case "json_schema":
			gen["responseMimeType"] = "application/json"
			if len(bytesTrim(t.Format.Schema)) > 0 {
				gen["responseJsonSchema"] = t.Format.Schema
			}
		}
	}
	if th := geminiThinking(t.Reasoning); th != nil {
		gen["thinkingConfig"] = th
	}
	putRaw(gen, "imageConfig", t.Native.Gemini.ImageConfig)
	return gen
}

func geminiThinking(r Reasoning) map[string]any {
	if r.Off {
		return map[string]any{"thinkingBudget": 0, "includeThoughts": false}
	}
	th := map[string]any{}
	if r.Effort != "" && r.Effort != "none" {
		level := r.Effort
		if level == "xhigh" || level == "max" {
			level = "high"
		}
		th["thinkingLevel"] = level
		th["includeThoughts"] = true
		return th
	}
	if r.Budget != nil {
		th["thinkingBudget"] = *r.Budget
		th["includeThoughts"] = true
		return th
	}
	if r.On {
		th["includeThoughts"] = true
		return th
	}
	return nil
}

type geminiGrounding struct {
	WebSearchQueries []string `json:"webSearchQueries"`
	GroundingChunks  []struct {
		Web *struct {
			URI   string `json:"uri"`
			Title string `json:"title"`
		} `json:"web"`
	} `json:"groundingChunks"`
}

func decodeGeminiReply(body []byte) (Reply, error) {
	body = geminiCamel(body)
	var g struct {
		Candidates []struct {
			Content struct {
				Role  string       `json:"role"`
				Parts []geminiPart `json:"parts"`
			} `json:"content"`
			FinishReason      string           `json:"finishReason"`
			FinishMessage     string           `json:"finishMessage"`
			GroundingMetadata *geminiGrounding `json:"groundingMetadata"`
		} `json:"candidates"`
		UsageMetadata json.RawMessage `json:"usageMetadata"`
		ModelVersion  string          `json:"modelVersion"`
		ResponseID    string          `json:"responseId"`
	}
	if err := json.Unmarshal(body, &g); err != nil {
		return Reply{}, fmt.Errorf("aiconv: invalid gemini reply: %w", err)
	}
	if len(g.Candidates) == 0 {
		return Reply{}, fmt.Errorf("aiconv: gemini reply has no candidates")
	}
	c := g.Candidates[0]
	stop := "stop"
	if c.FinishReason != "" {
		stop = stopFromGemini(c.FinishReason)
	}
	parts := geminiContent{Parts: c.Content.Parts}.parts()
	if p, ok := geminiFinishCall(c.FinishReason, c.FinishMessage); ok {
		parts = append(parts, p)
	}
	if s := geminiSearchPart(c.GroundingMetadata); s != nil {
		parts = append(parts, *s)
	}
	return Reply{
		ID: g.ResponseID, Model: g.ModelVersion, Parts: parts,
		Stop: stop, Usage: usageFromGemini(g.UsageMetadata),
	}, nil
}

func geminiSearchPart(gm *geminiGrounding) *Part {
	if gm == nil || len(gm.WebSearchQueries) == 0 {
		return nil
	}
	p := &Part{Kind: Search, Text: strings.Join(gm.WebSearchQueries, "; ")}
	for _, c := range gm.GroundingChunks {
		if c.Web != nil {
			p.Hits = append(p.Hits, Hit{URL: c.Web.URI, Title: c.Web.Title})
		}
	}
	return p
}

// geminiFinishCall recovers a tool call that Gemini reports only in
// finishMessage as call:default_api:name{...}.
func geminiFinishCall(reason, message string) (Part, bool) {
	if reason != "MALFORMED_FUNCTION_CALL" && reason != "UNEXPECTED_TOOL_CALL" {
		return Part{}, false
	}
	idx := strings.Index(message, "call:")
	if idx < 0 {
		return Part{}, false
	}
	rest := strings.TrimSpace(message[idx+len("call:"):])
	rest = strings.TrimPrefix(rest, "default_api:")
	brace := strings.IndexByte(rest, '{')
	if brace <= 0 {
		return Part{}, false
	}
	name := strings.TrimSpace(rest[:brace])
	if name == "" {
		return Part{}, false
	}
	argText := rest[brace:]
	if end := strings.LastIndexByte(argText, '}'); end >= 0 {
		argText = argText[:end+1]
	}
	args := parseArgs(argText)
	return Part{Kind: ToolCall, Name: geminiIRName(name), Args: args}, true
}

func encodeGeminiReply(r Reply, opt *Options) ([]byte, error) {
	parts, err := geminiParts(r.Parts, opt, false)
	if err != nil {
		return nil, err
	}
	if parts == nil {
		parts = []any{}
	}
	cand := map[string]any{
		"content":      map[string]any{"role": "model", "parts": parts},
		"finishReason": stopToGemini(r.Stop),
	}
	if gm := geminiGroundingOut(r.Parts); gm != nil {
		cand["groundingMetadata"] = gm
	}
	out := map[string]any{
		"candidates":    []any{cand},
		"usageMetadata": r.Usage.gemini(),
		"modelVersion":  r.Model,
	}
	if r.ID != "" {
		out["responseId"] = r.ID
	}
	return marshal(out)
}

// geminiGroundingOut collects Search parts into the candidate's
// groundingMetadata shape.
func geminiGroundingOut(parts []Part) map[string]any {
	var queries []string
	var chunks []any
	for _, p := range parts {
		if p.Kind != Search {
			continue
		}
		if p.Text != "" {
			queries = append(queries, p.Text)
		}
		for _, h := range p.Hits {
			chunks = append(chunks, map[string]any{"web": map[string]any{
				"uri": h.URL, "title": h.Title,
			}})
		}
	}
	if len(queries) == 0 && len(chunks) == 0 {
		return nil
	}
	gm := map[string]any{}
	if len(queries) > 0 {
		gm["webSearchQueries"] = queries
	}
	if len(chunks) > 0 {
		gm["groundingChunks"] = chunks
	}
	return gm
}

type geminiDecoder struct {
	started  bool
	searched bool
}

func (d *geminiDecoder) consume(_, data string, emit func(Event) error) error {
	body := []byte(data)
	var env struct {
		Response json.RawMessage `json:"response"`
	}
	if json.Unmarshal(body, &env) == nil && !blank(env.Response) {
		body = env.Response
	}
	body = geminiCamel(body)
	reply, err := decodeGeminiReply(body)
	if err != nil {
		var doc map[string]json.RawMessage
		if json.Unmarshal(body, &doc) == nil && !blank(doc["error"]) {
			return emit(eventError(doc["error"]))
		}
		return err
	}
	if !d.started && (reply.Model != "" || reply.ID != "") {
		d.started = true
		if err := emit(Event{Kind: evStart, ID: reply.ID, Model: reply.Model}); err != nil {
			return err
		}
	}
	toolN := 0
	for _, p := range reply.Parts {
		if p.Kind == Search && d.searched {
			continue
		}
		ev := partEvent(p)
		if p.Kind == ToolCall {
			ev.Index = toolN
			ev.HasIndex = true
			if err := emit(ev); err != nil {
				return err
			}
			ev = Event{Kind: evToolArgs, Index: toolN, HasIndex: true, Text: argsString(p.Args)}
			toolN++
		}
		if p.Kind == Text && p.Text == "" && p.Signature == "" {
			continue
		}
		if p.Kind == Search {
			d.searched = true
		}
		if err := emit(ev); err != nil {
			return err
		}
	}
	if reply.Usage != (Usage{}) {
		if err := emit(Event{Kind: evUsage, Usage: reply.Usage}); err != nil {
			return err
		}
	}
	// A chunk with finishReason STOP still has to end the reply. decodeGeminiReply
	// maps an empty finish reason and STOP both to stop, so look at the raw chunk.
	var raw struct {
		Candidates []struct {
			FinishReason string `json:"finishReason"`
		} `json:"candidates"`
	}
	_ = json.Unmarshal(body, &raw)
	finish := ""
	if len(raw.Candidates) > 0 {
		finish = raw.Candidates[0].FinishReason
	}
	if hasCalls(reply.Parts) && (finish == "" || stopFromGemini(finish) == "stop") {
		return emit(Event{Kind: evStop, Stop: "tool"})
	}
	if finish != "" {
		return emit(Event{Kind: evStop, Stop: stopFromGemini(finish)})
	}
	return nil
}

type geminiEncoder struct {
	w       *sseW
	opt     *Options
	model   string
	id      string
	closed  bool
	usage   Usage
	stop    string
	call    *Part
	args    strings.Builder
	callIdx int
}

func newGeminiEncoder(w *sseW, opt *Options) *geminiEncoder { return &geminiEncoder{w: w, opt: opt} }

func (e *geminiEncoder) emit(ev Event) error {
	if e.closed {
		return nil
	}
	switch ev.Kind {
	case evStart:
		e.model, e.id = ev.Model, ev.ID
		e.usage.merge(ev.Usage)
	case evText:
		if ev.Text == "" && ev.Signature == "" {
			return nil
		}
		if err := e.flushCall(); err != nil {
			return err
		}
		part := map[string]any{"text": ev.Text}
		if ev.Signature != "" && ev.SignedBy == "gemini" {
			part["thoughtSignature"] = ev.Signature
		}
		return e.chunk([]any{part}, "")
	case evThink:
		if ev.Text == "" {
			return nil
		}
		if err := e.flushCall(); err != nil {
			return err
		}
		return e.chunk([]any{map[string]any{"text": ev.Text, "thought": true}}, "")
	case evToolStart:
		if err := e.flushCall(); err != nil {
			return err
		}
		e.call = &Part{Kind: ToolCall, ID: ev.ID, Name: ev.Name, Signature: ev.Signature, SignedBy: ev.SignedBy}
	case evToolArgs:
		e.args.WriteString(ev.Text)
	case evImage:
		if err := e.flushCall(); err != nil {
			return err
		}
		return e.chunk([]any{geminiMedia(Part{Kind: Image, MediaType: ev.MediaType, Data: ev.Text, URL: ev.URL}, true)}, "")
	case evSearch:
		if err := e.flushCall(); err != nil {
			return err
		}
		return e.chunkMeta(nil, geminiGroundingOut([]Part{{Kind: Search, Text: ev.Text, Hits: ev.Hits}}), "")
	case evUsage:
		e.usage.merge(ev.Usage)
	case evStop:
		e.stop = ev.Stop
		return e.close()
	case evError:
		e.closed = true
		code := ev.Status
		if code == 0 {
			code = 502
		}
		status := ev.Code
		if status == "" {
			status = "UNAVAILABLE"
		}
		return e.w.send("", map[string]any{"error": map[string]any{
			"code": code, "message": ev.Text, "status": status,
		}})
	}
	return nil
}

func (e *geminiEncoder) flushCall() error {
	if e.call == nil {
		return nil
	}
	call := map[string]any{"name": geminiWireName(e.call.Name), "args": argsObject(parseArgs(e.args.String()))}
	if e.call.ID != "" {
		call["id"] = e.call.ID
	} else {
		call["id"] = fmt.Sprintf("call_%d", e.callIdx)
	}
	part := map[string]any{"functionCall": call}
	if e.call.Signature != "" && e.call.SignedBy == "gemini" {
		part["thoughtSignature"] = e.call.Signature
	}
	e.call = nil
	e.args.Reset()
	e.callIdx++
	return e.chunk([]any{part}, "")
}

func (e *geminiEncoder) chunk(parts []any, finish string) error {
	return e.chunkMeta(parts, nil, finish)
}

func (e *geminiEncoder) chunkMeta(parts []any, grounding map[string]any, finish string) error {
	e.model = e.opt.model(e.model)
	if parts == nil {
		parts = []any{}
	}
	cand := map[string]any{"content": map[string]any{"role": "model", "parts": parts}}
	if grounding != nil {
		cand["groundingMetadata"] = grounding
	}
	if finish != "" {
		cand["finishReason"] = finish
	}
	body := map[string]any{"candidates": []any{cand}, "modelVersion": e.model}
	if e.id != "" {
		body["responseId"] = e.id
	}
	return e.w.send("", body)
}

func (e *geminiEncoder) close() error {
	if e.closed {
		return nil
	}
	if err := e.flushCall(); err != nil {
		return err
	}
	e.closed = true
	if e.stop == "" {
		e.stop = "stop"
	}
	e.model = e.opt.model(e.model)
	return e.w.send("", map[string]any{
		"candidates": []any{map[string]any{
			"content":      map[string]any{"role": "model", "parts": []any{}},
			"finishReason": stopToGemini(e.stop),
		}},
		"usageMetadata": e.usage.gemini(),
		"modelVersion":  e.model,
	})
}

func (e *geminiEncoder) finish() error { return e.close() }
