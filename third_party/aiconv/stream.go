package aiconv

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

// EventKind is one step of a streaming reply.
type EventKind int

const (
	evStart EventKind = iota
	evText
	evThinkStart
	evThink
	evToolStart
	evToolArgs
	evImage
	evSearch
	evUsage
	evStop
	evError
)

// Event is one step of a streaming reply in the intermediate form.
type Event struct {
	Kind EventKind
	Text string
	ID   string
	Name string
	// ToolKind and Namespace let a Responses encoder restore custom,
	// namespace, and tool_search calls while streaming. Other encoders ignore
	// them.
	ToolKind  string
	Namespace string
	Model     string
	Stop      string
	Usage     Usage
	Hits      []Hit
	Signature string
	// SignedBy is "anthropic" or "gemini" for Signature; an encoder only
	// writes back its own protocol's signature.
	SignedBy  string
	Sealed    json.RawMessage
	SealedBy  string
	MediaType string
	URL       string
	Index     int
	HasIndex  bool
	// Estimated is Anthropic's progress count on an otherwise empty
	// thinking_delta. Only the Anthropic encoder writes it back.
	Estimated *int
	// Error fidelity. Code, Status, and Said come from the source error
	// object; encoders use them where the target has room and ignore them
	// elsewhere.
	Code      string
	Status    int
	RequestID string
	Said      json.RawMessage
	// SafeguardResults and StopDetails are Anthropic-only.
	SafeguardResults json.RawMessage
	StopDetails      json.RawMessage
}

var errStop = errors.New("aiconv: stop")

// ConvertStream reads a reply stream in from and writes one in to.
// Chat, Responses, Anthropic and Gemini streams are SSE. Ollama's is NDJSON.
// The same protocol is copied through. An error that is the whole reply is
// returned and nothing is written. An error after the reply has already said
// something is written in the target shape and returned as well.
func ConvertStream(from, to Protocol, src io.Reader, dst io.Writer, opt *Options) error {
	fp, tp, err := pair(from, to)
	if err != nil {
		return err
	}
	if src == nil || dst == nil {
		return fmt.Errorf("aiconv: nil stream")
	}
	if fp == tp {
		_, err := io.Copy(dst, src)
		return err
	}
	enc := newEncoder(tp, dst, opt)
	var said bool
	var fail error
	err = readStream(fp, src, func(ev Event) error {
		if ev.Kind == evError && ev.Text != "" {
			fail = streamWireError(fp, ev)
			if said {
				_ = enc.emit(ev)
			}
			return errStop
		}
		if says(ev) {
			said = true
		}
		return enc.emit(ev)
	})
	if err != nil {
		return err
	}
	if fail != nil {
		return fail
	}
	if !said {
		return fmt.Errorf("aiconv: empty reply")
	}
	return enc.finish()
}

func streamWireError(p Protocol, ev Event) error {
	return &WireError{
		Protocol: p, Type: ev.Code, Code: ev.Code, Status: ev.Status,
		Message: ev.Text, Said: ev.Said,
	}
}

func says(ev Event) bool {
	switch ev.Kind {
	case evText, evThink:
		return ev.Text != "" || len(ev.Sealed) > 0 || ev.Signature != ""
	case evToolStart, evToolArgs, evImage, evSearch:
		return true
	default:
		return false
	}
}

type streamDec interface {
	consume(event, data string, emit func(Event) error) error
}

type streamEnc interface {
	emit(Event) error
	finish() error
}

func newDecoder(p Protocol) streamDec {
	switch p {
	case Chat:
		return &chatDecoder{}
	case Responses:
		return &respDecoder{}
	case Anthropic:
		return &anthDecoder{}
	case Gemini:
		return &geminiDecoder{}
	default:
		return &ollamaDecoder{}
	}
}

func newEncoder(p Protocol, dst io.Writer, opt *Options) streamEnc {
	switch p {
	case Chat:
		return newChatEncoder(&sseW{w: dst}, opt)
	case Responses:
		return newResponsesEncoder(&sseW{w: dst}, opt)
	case Anthropic:
		return newAnthropicEncoder(&sseW{w: dst}, opt)
	case Gemini:
		return newGeminiEncoder(&sseW{w: dst}, opt)
	default:
		return newOllamaEncoder(&ndW{w: dst}, opt)
	}
}

func readStream(p Protocol, r io.Reader, emit func(Event) error) error {
	d := newDecoder(p)
	call := func(event, data string) error {
		if data == "" || data == "[DONE]" {
			return nil
		}
		return d.consume(event, data, emit)
	}
	var err error
	if p == Ollama {
		err = readNDJSON(r, func(line string) error { return call("", line) })
	} else {
		err = readSSE(r, call)
	}
	if err == nil && !errors.Is(err, errStop) {
		if end, ok := d.(interface{ end(func(Event) error) error }); ok {
			err = end.end(emit)
		}
	}
	if errors.Is(err, errStop) {
		return nil
	}
	return err
}

func readSSE(r io.Reader, fn func(event, data string) error) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	var event, data strings.Builder
	flush := func() error {
		if data.Len() == 0 && event.Len() == 0 {
			return nil
		}
		err := fn(strings.TrimSpace(event.String()), strings.TrimSpace(data.String()))
		event.Reset()
		data.Reset()
		return err
	}
	for sc.Scan() {
		line := strings.TrimRight(sc.Text(), "\r")
		if strings.TrimSpace(line) == "" {
			if err := flush(); err != nil {
				return err
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		if rest, ok := strings.CutPrefix(line, "event:"); ok {
			event.Reset()
			event.WriteString(strings.TrimSpace(rest))
			continue
		}
		if rest, ok := strings.CutPrefix(line, "data:"); ok {
			if data.Len() > 0 {
				data.WriteByte('\n')
			}
			data.WriteString(strings.TrimSpace(rest))
		}
	}
	if err := flush(); err != nil {
		return err
	}
	return sc.Err()
}

func readNDJSON(r io.Reader, fn func(line string) error) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		if err := fn(line); err != nil {
			return err
		}
	}
	return sc.Err()
}

type sseW struct{ w io.Writer }

func (s *sseW) send(event string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	var buf bytes.Buffer
	if event != "" {
		buf.WriteString("event: ")
		buf.WriteString(event)
		buf.WriteByte('\n')
	}
	buf.WriteString("data: ")
	buf.Write(b)
	buf.WriteString("\n\n")
	if _, err := s.w.Write(buf.Bytes()); err != nil {
		return err
	}
	if f, ok := s.w.(interface{ Flush() }); ok {
		f.Flush()
	}
	return nil
}

type ndW struct{ w io.Writer }

func (n *ndW) send(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	if _, err := n.w.Write(b); err != nil {
		return err
	}
	if f, ok := n.w.(interface{ Flush() }); ok {
		f.Flush()
	}
	return nil
}

func streamShaped(p Protocol, body []byte) bool {
	if sseShaped(body) {
		return true
	}
	return p == Ollama && ndjsonShaped(body)
}

func sseShaped(body []byte) bool {
	for _, line := range bytes.Split(body, []byte("\n")) {
		line = bytes.TrimSpace(line)
		if bytes.HasPrefix(line, []byte("data:")) || bytes.HasPrefix(line, []byte("event:")) {
			return true
		}
	}
	return false
}

func ndjsonShaped(body []byte) bool {
	n := 0
	for _, line := range bytes.Split(body, []byte("\n")) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		if line[0] != '{' {
			return false
		}
		n++
	}
	return n >= 2
}

type collector struct {
	reply Reply
	tools []*toolBuf
	fresh bool
}

type toolBuf struct {
	index int
	part  int
	buf   strings.Builder
}

func collectReply(p Protocol, body []byte) (Reply, error) {
	var c collector
	var said bool
	var fail error
	err := readStream(p, bytes.NewReader(body), func(ev Event) error {
		if ev.Kind == evError && ev.Text != "" {
			fail = streamWireError(p, ev)
			return errStop
		}
		if says(ev) {
			said = true
		}
		c.add(ev)
		return nil
	})
	if err != nil {
		return Reply{}, err
	}
	if fail != nil {
		return Reply{}, fail
	}
	if !said {
		return Reply{}, fmt.Errorf("aiconv: empty reply")
	}
	return c.finish(), nil
}

func (c *collector) add(ev Event) {
	switch ev.Kind {
	case evStart:
		if ev.ID != "" {
			c.reply.ID = ev.ID
		}
		if ev.Model != "" {
			c.reply.Model = ev.Model
		}
		c.reply.Usage.merge(ev.Usage)
	case evText:
		c.addText(Text, ev.Text, false)
		if (ev.Signature != "" || ev.SignedBy != "") && len(c.reply.Parts) > 0 {
			c.reply.Parts[len(c.reply.Parts)-1].Signature = ev.Signature
			c.reply.Parts[len(c.reply.Parts)-1].SignedBy = ev.SignedBy
		}
	case evThinkStart:
		c.fresh = true
	case evThink:
		if len(ev.Sealed) > 0 {
			c.reply.Parts = append(c.reply.Parts, Part{Kind: Thinking, Sealed: ev.Sealed, SealedBy: ev.SealedBy, Text: ev.Text})
			c.fresh = false
			return
		}
		c.addText(Thinking, ev.Text, c.fresh)
		c.fresh = false
		if (ev.Signature != "" || ev.SignedBy != "") && len(c.reply.Parts) > 0 {
			c.reply.Parts[len(c.reply.Parts)-1].Signature = ev.Signature
			c.reply.Parts[len(c.reply.Parts)-1].SignedBy = ev.SignedBy
		}
	case evToolStart:
		tb := c.tool(ev)
		if ev.ID != "" {
			c.reply.Parts[tb.part].ID = ev.ID
		}
		if ev.Name != "" {
			c.reply.Parts[tb.part].Name = ev.Name
		}
		if ev.Signature != "" || ev.SignedBy != "" {
			c.reply.Parts[tb.part].Signature = ev.Signature
			c.reply.Parts[tb.part].SignedBy = ev.SignedBy
		}
	case evToolArgs:
		tb := c.tool(ev)
		tb.buf.WriteString(ev.Text)
	case evImage:
		c.reply.Parts = append(c.reply.Parts, Part{Kind: Image, MediaType: ev.MediaType, Data: ev.Text, URL: ev.URL})
	case evSearch:
		c.reply.Parts = append(c.reply.Parts, Part{Kind: Search, Text: ev.Text, Hits: ev.Hits})
	case evUsage:
		c.reply.Usage.merge(ev.Usage)
	case evStop:
		if ev.Stop != "" {
			c.reply.Stop = ev.Stop
		}
	case evError:
		// collectReply returns errors before adding them. An error event with
		// no text carries nothing to collect.
	}
}

func (c *collector) addText(kind Kind, s string, fresh bool) {
	if s == "" && !fresh {
		return
	}
	n := len(c.reply.Parts)
	if !fresh && n > 0 && c.reply.Parts[n-1].Kind == kind {
		c.reply.Parts[n-1].Text += s
		return
	}
	if s == "" {
		return
	}
	c.reply.Parts = append(c.reply.Parts, Part{Kind: kind, Text: s})
}

func (c *collector) tool(ev Event) *toolBuf {
	if ev.HasIndex {
		for _, tb := range c.tools {
			if tb.index == ev.Index {
				return tb
			}
		}
	} else if ev.Kind == evToolArgs && len(c.tools) > 0 {
		return c.tools[len(c.tools)-1]
	}
	idx := len(c.tools)
	if ev.HasIndex {
		idx = ev.Index
	}
	c.reply.Parts = append(c.reply.Parts, Part{Kind: ToolCall})
	tb := &toolBuf{index: idx, part: len(c.reply.Parts) - 1}
	c.tools = append(c.tools, tb)
	return tb
}

func (c *collector) finish() Reply {
	for _, tb := range c.tools {
		c.reply.Parts[tb.part].Args = parseArgs(tb.buf.String())
	}
	c.reply.Stop = withToolStop(c.reply.Stop, c.reply.Parts)
	return c.reply
}
