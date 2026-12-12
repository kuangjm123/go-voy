package codec

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"

	"github.com/kuangjm123/aiconv"
)

const (
	defaultMaxJSONDepth   = 32
	defaultMaxModelLength = 128
)

func toAiconvProtocol(p Protocol) aiconv.Protocol {
	switch p {
	case ProtocolAnthropicMessages:
		return aiconv.Anthropic
	case ProtocolOpenAIResponses:
		return aiconv.Responses
	default:
		return aiconv.Chat
	}
}

// CheckJSONDepth verifies that JSON nesting depth does not exceed limit.
func CheckJSONDepth(data []byte, limit int) error {
	if limit <= 0 {
		limit = defaultMaxJSONDepth
	}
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

// ExtractRequestMeta validates content type, JSON depth, and top-level
// model/stream fields across Chat Completions, Responses, and Anthropic Messages.
func ExtractRequestMeta(_ Protocol, contentType string, body []byte, maxDepth, maxModelLen int) (RequestMeta, error) {
	if maxDepth <= 0 {
		maxDepth = defaultMaxJSONDepth
	}
	if maxModelLen <= 0 {
		maxModelLen = defaultMaxModelLength
	}
	if contentType != "" {
		mediaType := strings.ToLower(strings.TrimSpace(strings.Split(contentType, ";")[0]))
		if mediaType != "application/json" {
			return RequestMeta{}, fmt.Errorf("unsupported Content-Type %q: expected application/json", mediaType)
		}
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return RequestMeta{}, errors.New("request body is empty")
	}
	if err := CheckJSONDepth(body, maxDepth); err != nil {
		return RequestMeta{}, err
	}

	var obj map[string]json.RawMessage
	if err := json.Unmarshal(body, &obj); err != nil {
		return RequestMeta{}, fmt.Errorf("malformed JSON body: %w", err)
	}
	rawModel, ok := obj["model"]
	if !ok {
		return RequestMeta{}, errors.New("missing required field \"model\"")
	}
	var model string
	if err := json.Unmarshal(rawModel, &model); err != nil {
		return RequestMeta{}, errors.New("field \"model\" must be a string")
	}
	model = strings.TrimSpace(model)
	if model == "" {
		return RequestMeta{}, errors.New("field \"model\" must be non-empty")
	}
	if len(model) > maxModelLen {
		return RequestMeta{}, fmt.Errorf("field \"model\" exceeds %d bytes", maxModelLen)
	}

	var stream bool
	if rawStream, ok := obj["stream"]; ok {
		trimmed := bytes.TrimSpace(rawStream)
		if len(trimmed) > 0 && string(trimmed) != "null" {
			if err := json.Unmarshal(trimmed, &stream); err != nil {
				return RequestMeta{}, errors.New("field \"stream\" must be a boolean")
			}
		}
	}
	return RequestMeta{Model: model, Stream: stream}, nil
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

// EncodeUpstreamRequest produces the upstream JSON request body.
// When from == to, it uses a zero-conversion fast path (preserving original
// bytes or rewriting only "model"). When from != to, it delegates to aiconv.
func EncodeUpstreamRequest(from, to Protocol, downstreamBody []byte, upstreamModel string) ([]byte, error) {
	if from == to {
		if upstreamModel == "" {
			return downstreamBody, nil
		}
		return RewriteModelInJSON(downstreamBody, upstreamModel)
	}
	var opt *aiconv.Options
	if upstreamModel != "" {
		opt = &aiconv.Options{Model: upstreamModel}
	}
	return aiconv.ConvertRequest(toAiconvProtocol(from), toAiconvProtocol(to), downstreamBody, opt)
}

// ExtractReplyUsage parses canonical token usage from an upstream JSON reply
// using aiconv when possible.
func ExtractReplyUsage(fromUpstream Protocol, statusCode int, upstreamBody []byte) TokenCounts {
	if statusCode < 200 || statusCode >= 300 || len(bytes.TrimSpace(upstreamBody)) == 0 {
		return TokenCounts{}
	}
	reply, err := aiconv.DecodeReply(toAiconvProtocol(fromUpstream), upstreamBody)
	if err != nil {
		return TokenCounts{}
	}
	prompt := int64(reply.Usage.Prompt())
	comp := int64(reply.Usage.Output)
	total := prompt + comp
	if total == 0 && prompt == 0 && comp == 0 {
		return TokenCounts{}
	}
	return TokenCounts{
		PromptTokens:     prompt,
		CompletionTokens: comp,
		TotalTokens:      total,
		Found:            true,
	}
}

// ConvertReply translates a complete non-streaming upstream reply to the
// downstream protocol and extracts canonical usage. Same-protocol replies keep
// the original payload verbatim.
func ConvertReply(fromUpstream, toDownstream Protocol, statusCode int, upstreamBody []byte) ([]byte, TokenCounts, error) {
	if statusCode < 200 || statusCode >= 300 {
		return upstreamBody, TokenCounts{}, nil
	}
	reply, err := aiconv.DecodeReply(toAiconvProtocol(fromUpstream), upstreamBody)
	if err != nil {
		if fromUpstream == toDownstream {
			return upstreamBody, TokenCounts{}, nil
		}
		return nil, TokenCounts{}, err
	}
	prompt := int64(reply.Usage.Prompt())
	comp := int64(reply.Usage.Output)
	usage := TokenCounts{
		PromptTokens:     prompt,
		CompletionTokens: comp,
		TotalTokens:      prompt + comp,
		Found:            prompt > 0 || comp > 0,
	}
	if fromUpstream == toDownstream {
		return upstreamBody, usage, nil
	}
	converted, err := aiconv.EncodeReply(toAiconvProtocol(toDownstream), reply, nil)
	if err != nil {
		return nil, usage, err
	}
	return converted, usage, nil
}

// StreamAdapter incrementally transforms upstream SSE frames into downstream SSE
// frames without buffering full prompt/completion history.
type StreamAdapter struct {
	sameProtocol bool
	reader       *syncChunkReader
	writer       *lockedBuffer
	closeOnce    sync.Once
	done         chan struct{}
	errMu        sync.Mutex
	err          error
}

// NewStreamAdapter creates an incremental streaming protocol converter.
func NewStreamAdapter(fromUpstream, toDownstream Protocol) *StreamAdapter {
	if fromUpstream == toDownstream {
		return &StreamAdapter{sameProtocol: true}
	}
	r := &syncChunkReader{
		inCh:     make(chan []byte),
		ackCh:    make(chan struct{}),
		closedCh: make(chan struct{}),
	}
	w := &lockedBuffer{}
	a := &StreamAdapter{
		reader: r,
		writer: w,
		done:   make(chan struct{}),
	}
	fp := toAiconvProtocol(fromUpstream)
	tp := toAiconvProtocol(toDownstream)
	go func() {
		defer close(a.done)
		err := aiconv.ConvertStream(fp, tp, r, w, nil)
		if err != nil {
			a.errMu.Lock()
			a.err = err
			a.errMu.Unlock()
		}
	}()
	return a
}

// Transform feeds an upstream chunk (and optional end-of-stream marker) and
// immediately returns any converted downstream SSE bytes ready so far.
func (a *StreamAdapter) Transform(chunk []byte, endStream bool) ([]byte, error) {
	if a == nil || a.sameProtocol {
		return chunk, nil
	}
	if len(chunk) > 0 {
		cp := append([]byte(nil), chunk...)
		select {
		case a.reader.inCh <- cp:
		case <-a.done:
		case <-a.reader.closedCh:
		}
		select {
		case <-a.reader.ackCh:
		case <-a.done:
		case <-a.reader.closedCh:
		}
	}
	if endStream {
		a.closeOnce.Do(func() {
			close(a.reader.closedCh)
			close(a.reader.inCh)
		})
		<-a.done
	}
	out := a.writer.drain()
	a.errMu.Lock()
	err := a.err
	a.errMu.Unlock()
	if err != nil {
		if !endStream || err.Error() != "aiconv: empty reply" {
			return out, err
		}
	}
	return out, nil
}

// Close ensures background converter resources are released if the stream ends early.
func (a *StreamAdapter) Close() {
	if a == nil || a.sameProtocol {
		return
	}
	a.closeOnce.Do(func() {
		close(a.reader.closedCh)
		close(a.reader.inCh)
	})
	<-a.done
}

type syncChunkReader struct {
	inCh          chan []byte
	ackCh         chan struct{}
	closedCh      chan struct{}
	rem           []byte
	hasPendingAck bool
}

func (r *syncChunkReader) Read(p []byte) (int, error) {
	if len(r.rem) == 0 {
		if r.hasPendingAck {
			r.hasPendingAck = false
			select {
			case r.ackCh <- struct{}{}:
			case <-r.closedCh:
				return 0, io.EOF
			}
		}
		select {
		case chunk, ok := <-r.inCh:
			if !ok {
				return 0, io.EOF
			}
			r.rem = chunk
			r.hasPendingAck = true
		case <-r.closedCh:
			return 0, io.EOF
		}
	}
	n := copy(p, r.rem)
	r.rem = r.rem[n:]
	return n, nil
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) drain() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.buf.Len() == 0 {
		return nil
	}
	out := append([]byte(nil), b.buf.Bytes()...)
	b.buf.Reset()
	return out
}
