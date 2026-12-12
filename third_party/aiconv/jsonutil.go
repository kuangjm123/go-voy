package aiconv

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"unicode"
)

func marshal(v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("aiconv: %w", err)
	}
	return b, nil
}

func bytesTrim(b []byte) []byte {
	return bytes.TrimSpace(b)
}

func blank(raw json.RawMessage) bool {
	s := strings.TrimSpace(string(raw))
	return s == "" || s == "null"
}

func asString(raw json.RawMessage) (string, bool) {
	if blank(raw) {
		return "", false
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s, true
	}
	return "", false
}

func reasoningText(raw json.RawMessage) string {
	if s, ok := asString(raw); ok {
		return s
	}
	var one struct {
		Text string `json:"text"`
	}
	if json.Unmarshal(raw, &one) == nil && one.Text != "" {
		return one.Text
	}
	var many []struct {
		Text    string `json:"text"`
		Summary []struct {
			Text string `json:"text"`
		} `json:"summary"`
	}
	if json.Unmarshal(raw, &many) == nil {
		var b strings.Builder
		for _, m := range many {
			b.WriteString(m.Text)
			for _, s := range m.Summary {
				b.WriteString(s.Text)
			}
		}
		return b.String()
	}
	return ""
}

func decodeStrings(raw json.RawMessage) []string {
	if blank(raw) {
		return nil
	}
	if s, ok := asString(raw); ok {
		if s == "" {
			return nil
		}
		return []string{s}
	}
	var out []string
	if json.Unmarshal(raw, &out) == nil {
		return out
	}
	return nil
}

func decodeToolChoice(raw json.RawMessage) string {
	if blank(raw) {
		return ""
	}
	var name string
	if json.Unmarshal(raw, &name) == nil {
		switch strings.ToLower(name) {
		case "auto", "none", "required":
			return strings.ToLower(name)
		default:
			return ""
		}
	}
	var o struct {
		Type     string `json:"type"`
		Name     string `json:"name"`
		Function struct {
			Name string `json:"name"`
		} `json:"function"`
	}
	if json.Unmarshal(raw, &o) != nil {
		return ""
	}
	n := o.Name
	if n == "" {
		n = o.Function.Name
	}
	switch strings.ToLower(o.Type) {
	case "function", "tool":
		if n != "" {
			return "name:" + n
		}
	case "any":
		return "required"
	case "auto", "none", "required":
		return strings.ToLower(o.Type)
	}
	if n != "" {
		return "name:" + n
	}
	return ""
}

func firstRaw(a, b json.RawMessage) json.RawMessage {
	if !blank(a) {
		return a
	}
	return b
}

// objectSchema makes a tool input schema acceptable to Anthropic and Gemini,
// which expect an object at the root. Empty schemas get an empty properties
// block; non-object roots keep their keywords and are marked object.
func objectSchema(raw json.RawMessage) json.RawMessage {
	raw = bytesTrim(raw)
	if len(raw) == 0 || string(raw) == "null" {
		return json.RawMessage(`{"type":"object","properties":{}}`)
	}
	var m map[string]json.RawMessage
	if json.Unmarshal(raw, &m) != nil {
		return json.RawMessage(`{"type":"object","properties":{}}`)
	}
	if typ, _ := asString(m["type"]); typ != "object" {
		m["type"] = json.RawMessage(`"object"`)
	}
	if _, ok := m["properties"]; !ok {
		if _, one := m["oneOf"]; !one {
			if _, anyOf := m["anyOf"]; !anyOf {
				if _, ref := m["$ref"]; !ref {
					m["properties"] = json.RawMessage(`{}`)
				}
			}
		}
	}
	b, err := json.Marshal(m)
	if err != nil {
		return json.RawMessage(`{"type":"object","properties":{}}`)
	}
	return b
}

func rawObject(raw json.RawMessage) (map[string]json.RawMessage, error) {
	if blank(raw) {
		return nil, nil
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	return m, nil
}

func dropKey(raw json.RawMessage, key string) json.RawMessage {
	m, err := rawObject(raw)
	if err != nil || len(m) == 0 {
		return nil
	}
	delete(m, key)
	if len(m) == 0 {
		return nil
	}
	b, err := json.Marshal(m)
	if err != nil {
		return nil
	}
	return b
}

func putRaw(m map[string]any, k string, raw json.RawMessage) {
	if !blank(raw) {
		m[k] = raw
	}
}

// anthOutID maps an arbitrary tool ID to Anthropic's [A-Za-z0-9_-] alphabet.
// Unsafe IDs become mp_<base64url>, which anthInID reverses. The mp_ prefix is
// itself legal, so an input that already looks like an encoded ID decodes.
func anthOutID(id string) string {
	if id == "" {
		return "toolu_" + newID()
	}
	// mp_ itself is a legal prefix, so an ID that already starts with it is
	// encoded too; this makes our own round trips unambiguous.
	if anthIDSafe(id) && !strings.HasPrefix(id, "mp_") {
		return id
	}
	return "mp_" + base64.RawURLEncoding.EncodeToString([]byte(id))
}

func anthInID(id string) string {
	if s, ok := strings.CutPrefix(id, "mp_"); ok {
		if b, err := base64.RawURLEncoding.DecodeString(s); err == nil {
			return string(b)
		}
	}
	return id
}

func anthIDSafe(id string) bool {
	if id == "" {
		return false
	}
	for _, r := range id {
		if r > unicode.MaxASCII || !(unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '-') {
			return false
		}
	}
	return true
}

func asInt(raw json.RawMessage) int {
	s := rawString(raw)
	if s == "" {
		return 0
	}
	n, _ := strconv.Atoi(s)
	return n
}

// rawString reads a JSON string, number, or bool as text.
func rawString(raw json.RawMessage) string {
	if blank(raw) {
		return ""
	}
	if s, ok := asString(raw); ok {
		return s
	}
	var n json.Number
	if json.Unmarshal(raw, &n) == nil {
		return n.String()
	}
	var b bool
	if json.Unmarshal(raw, &b) == nil {
		return strconv.FormatBool(b)
	}
	return ""
}

func callID(id string) string {
	if strings.TrimSpace(id) == "" {
		return "call_" + newID()
	}
	return id
}

func mediaOr(mt, fallback string) string {
	if strings.TrimSpace(mt) == "" {
		return fallback
	}
	return mt
}
