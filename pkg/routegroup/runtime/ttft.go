package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"time"
)

const (
	// MaxFirstTokenScanBytes caps SSE scanning memory (8 MiB per spec).
	MaxFirstTokenScanBytes = 8 << 20
)

// ErrFirstTokenTimeout is returned when an upstream stream fails to produce any
// content token before Group.FirstToken elapses.
var ErrFirstTokenTimeout = errors.New("first token timeout")

// FlowMark records cumulative output bytes and timestamp for accurate TPS estimation.
type FlowMark struct {
	At    time.Time
	Bytes int
}

// FirstTokenScanner performs lightweight SSE byte-stream inspection (up to 8 MiB)
// to measure TTFT (first text/thinking/tool byte), FirstText, thinking start,
// and flow marks for TPS computation.
type FirstTokenScanner struct {
	startedAt     time.Time
	scannedBytes  int
	buf           []byte
	FirstContent  time.Time
	FirstText     time.Time
	ThinkingStart time.Time
	Marks         []FlowMark
	outputBytes   int
}

// NewFirstTokenScanner creates a FirstTokenScanner anchored at startedAt.
func NewFirstTokenScanner(startedAt time.Time) *FirstTokenScanner {
	if startedAt.IsZero() {
		startedAt = time.Now()
	}
	return &FirstTokenScanner{startedAt: startedAt}
}

// Feed inspects a raw SSE chunk without copying the caller's stream.
func (s *FirstTokenScanner) Feed(chunk []byte) {
	if s == nil || len(chunk) == 0 || s.scannedBytes >= MaxFirstTokenScanBytes {
		return
	}
	now := time.Now()
	rem := MaxFirstTokenScanBytes - s.scannedBytes
	if len(chunk) > rem {
		chunk = chunk[:rem]
	}
	s.scannedBytes += len(chunk)
	s.buf = append(s.buf, chunk...)

	for {
		idx := bytes.IndexByte(s.buf, '\n')
		if idx < 0 {
			break
		}
		line := bytes.TrimSpace(s.buf[:idx])
		s.buf = s.buf[idx+1:]
		if !bytes.HasPrefix(line, []byte("data:")) {
			continue
		}
		payload := bytes.TrimSpace(line[5:])
		if len(payload) == 0 || bytes.Equal(payload, []byte("[DONE]")) {
			continue
		}
		s.inspectEvent(payload, now)
	}
}

func (s *FirstTokenScanner) inspectEvent(payload []byte, now time.Time) {
	var raw map[string]any
	if json.Unmarshal(payload, &raw) != nil {
		return
	}
	kind, deltaLen := detectSSEContent(raw)
	if kind == "" {
		return
	}
	if s.FirstContent.IsZero() {
		s.FirstContent = now
	}
	if kind == "thinking" && s.ThinkingStart.IsZero() {
		s.ThinkingStart = now
	}
	if kind == "text" && s.FirstText.IsZero() {
		s.FirstText = now
	}
	if deltaLen > 0 {
		s.outputBytes += deltaLen
		if len(s.Marks) < 64 {
			s.Marks = append(s.Marks, FlowMark{At: now, Bytes: s.outputBytes})
		} else {
			s.Marks[len(s.Marks)-1] = FlowMark{At: now, Bytes: s.outputBytes}
		}
	}
}

// HasFirstContent reports whether any text, thinking, or tool-call content arrived.
func (s *FirstTokenScanner) HasFirstContent() bool {
	return s != nil && !s.FirstContent.IsZero()
}

// TTFTMs returns time-to-first-content in milliseconds (0 if none received).
func (s *FirstTokenScanner) TTFTMs() float64 {
	if s == nil || s.FirstContent.IsZero() {
		return 0
	}
	ms := float64(s.FirstContent.Sub(s.startedAt).Microseconds()) / 1000.0
	if ms < 1 {
		return 1
	}
	return ms
}

// EstimateTPS calculates throughput (tokens/sec) from observed completionTokens
// (falling back to ~4 bytes/token from flowMarks) across active generation span.
func (s *FirstTokenScanner) EstimateTPS(completionTokens int64) float64 {
	if s == nil || s.FirstContent.IsZero() || len(s.Marks) < 2 {
		return 0
	}
	last := s.Marks[len(s.Marks)-1]
	dur := last.At.Sub(s.FirstContent).Seconds()
	if dur <= 0.05 {
		return 0
	}
	toks := float64(completionTokens)
	if toks <= 0 {
		toks = float64(last.Bytes) / 4.0
	}
	if toks <= 0 {
		return 0
	}
	return toks / dur
}

func detectSSEContent(raw map[string]any) (string, int) {
	// OpenAI Chat Completions: choices[0].delta.{content, reasoning_content, tool_calls}
	if choices, ok := raw["choices"].([]any); ok && len(choices) > 0 {
		if c0, ok := choices[0].(map[string]any); ok {
			if delta, ok := c0["delta"].(map[string]any); ok {
				if txt, _ := delta["content"].(string); txt != "" {
					return "text", len(txt)
				}
				if r, _ := delta["reasoning_content"].(string); r != "" {
					return "thinking", len(r)
				}
				if r, _ := delta["reasoning"].(string); r != "" {
					return "thinking", len(r)
				}
				if tc, ok := delta["tool_calls"].([]any); ok && len(tc) > 0 {
					return "tool", 16
				}
			}
		}
	}
	// Anthropic Messages: content_block_delta / content_block_start
	if evType, _ := raw["type"].(string); evType != "" {
		switch evType {
		case "content_block_delta":
			if delta, ok := raw["delta"].(map[string]any); ok {
				dt, _ := delta["type"].(string)
				switch dt {
				case "text_delta":
					if txt, _ := delta["text"].(string); txt != "" {
						return "text", len(txt)
					}
				case "thinking_delta":
					if txt, _ := delta["thinking"].(string); txt != "" {
						return "thinking", len(txt)
					}
				case "input_json_delta":
					if pj, _ := delta["partial_json"].(string); pj != "" {
						return "tool", len(pj)
					}
				}
			}
		case "response.output_text.delta":
			if d, _ := raw["delta"].(string); d != "" {
				return "text", len(d)
			}
		case "response.reasoning_summary_text.delta":
			if d, _ := raw["delta"].(string); d != "" {
				return "thinking", len(d)
			}
		case "response.function_call_arguments.delta":
			if d, _ := raw["delta"].(string); d != "" {
				return "tool", len(d)
			}
		}
	}
	// Gemini: candidates[0].content.parts
	if cands, ok := raw["candidates"].([]any); ok && len(cands) > 0 {
		if c0, ok := cands[0].(map[string]any); ok {
			if content, ok := c0["content"].(map[string]any); ok {
				if parts, ok := content["parts"].([]any); ok {
					for _, p := range parts {
						pm, _ := p.(map[string]any)
						if txt, _ := pm["text"].(string); txt != "" {
							if thought, _ := pm["thought"].(bool); thought {
								return "thinking", len(txt)
							}
							return "text", len(txt)
						}
						if _, hasFC := pm["functionCall"]; hasFC {
							return "tool", 16
						}
					}
				}
			}
		}
	}
	return "", 0
}

type readRes struct {
	data []byte
	err  error
}

// WaitForFirstToken reads from src until the first content token arrives or timeout
// elapses. If content arrives in time, it returns an io.ReadCloser that replays
// the buffered prefix followed by the rest of src with zero byte loss.
// If timeout elapses before any content byte, src is closed and ErrFirstTokenTimeout is returned.
func WaitForFirstToken(ctx context.Context, src io.ReadCloser, timeout time.Duration, startedAt time.Time) (io.ReadCloser, *FirstTokenScanner, error) {
	scanner := NewFirstTokenScanner(startedAt)
	if timeout <= 0 || src == nil {
		return src, scanner, nil
	}

	ch := make(chan readRes, 4)
	stopCh := make(chan struct{})

	go func() {
		buf := make([]byte, 4096)
		for {
			n, err := src.Read(buf)
			var cp []byte
			if n > 0 {
				cp = make([]byte, n)
				copy(cp, buf[:n])
			}
			select {
			case ch <- readRes{data: cp, err: err}:
			case <-stopCh:
				return
			}
			if err != nil {
				return
			}
		}
	}()

	var prefix bytes.Buffer
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			close(stopCh)
			_ = src.Close()
			return nil, scanner, ctx.Err()
		case <-timer.C:
			close(stopCh)
			_ = src.Close()
			return nil, scanner, ErrFirstTokenTimeout
		case res := <-ch:
			if len(res.data) > 0 {
				prefix.Write(res.data)
				scanner.Feed(res.data)
				if scanner.HasFirstContent() || prefix.Len() >= MaxFirstTokenScanBytes {
					// Content arrived! Hand back composite stream (prefix + live channel/src).
					return &prefixedStream{
						prefix: bytes.NewReader(prefix.Bytes()),
						ch:     ch,
						stopCh: stopCh,
						src:    src,
					}, scanner, nil
				}
			}
			if res.err != nil {
				if res.err == io.EOF && prefix.Len() > 0 {
					close(stopCh)
					_ = src.Close()
					return io.NopCloser(bytes.NewReader(prefix.Bytes())), scanner, nil
				}
				close(stopCh)
				_ = src.Close()
				if strings.Contains(strings.ToLower(res.err.Error()), "timeout") {
					return nil, scanner, ErrFirstTokenTimeout
				}
				return nil, scanner, res.err
			}
		}
	}
}

type prefixedStream struct {
	prefix  *bytes.Reader
	ch      <-chan readRes
	stopCh  chan struct{}
	src     io.ReadCloser
	pending []byte
	done    bool
	closed  bool
}

func (p *prefixedStream) Read(b []byte) (int, error) {
	if p.prefix != nil && p.prefix.Len() > 0 {
		return p.prefix.Read(b)
	}
	if len(p.pending) > 0 {
		n := copy(b, p.pending)
		p.pending = p.pending[n:]
		return n, nil
	}
	if p.done {
		return 0, io.EOF
	}
	res, ok := <-p.ch
	if !ok {
		p.done = true
		return 0, io.EOF
	}
	if len(res.data) > 0 {
		n := copy(b, res.data)
		if n < len(res.data) {
			p.pending = res.data[n:]
		}
		if res.err != nil {
			p.done = true
		}
		return n, nil
	}
	if res.err != nil {
		p.done = true
		return 0, res.err
	}
	return 0, nil
}

func (p *prefixedStream) Close() error {
	if !p.closed {
		p.closed = true
		close(p.stopCh)
	}
	if p.src != nil {
		return p.src.Close()
	}
	return nil
}
