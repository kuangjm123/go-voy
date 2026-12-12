package aiconv

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

// MediaPolicy chooses what happens to a file the target protocol cannot carry.
type MediaPolicy int

const (
	// MediaPlaceholder replaces the file with a one-line note of its type and URL.
	MediaPlaceholder MediaPolicy = iota
	// MediaError fails the conversion instead.
	MediaError
)

// Options changes a conversion. Nil is the same as a zero Options.
type Options struct {
	// Model replaces the model written into a converted body.
	// A same-protocol body is returned unchanged, and this field is not applied.
	Model string
	// RejectTemperature leaves temperature and top_p out.
	RejectTemperature bool
	// Media is what happens to a file, or to an image that has only a URL
	// when the target can take inline bytes alone. Ollama is that target.
	// An image the target has no image slot for is always an error.
	Media MediaPolicy
	// OllamaGenerate writes Ollama's /api/generate shape: prompt and response,
	// rather than /api/chat's messages.
	OllamaGenerate bool
	// AnthropicReplayThinking writes unsigned thinking blocks into an Anthropic
	// request history. The default drops them because Anthropic rejects
	// thinking text without a signature unless the upstream explicitly asks
	// for replay (for example DeepSeek's Anthropic endpoint).
	AnthropicReplayThinking bool
}

func (o *Options) rejectTemp() bool { return o != nil && o.RejectTemperature }

func (o *Options) replayThinking() bool {
	return o != nil && o.AnthropicReplayThinking
}

func (o *Options) mediaError() bool { return o != nil && o.Media == MediaError }

func (o *Options) generate() bool { return o != nil && o.OllamaGenerate }

func (o *Options) model(fallback string) string {
	if o != nil && o.Model != "" {
		return o.Model
	}
	return fallback
}

// WireError is a vendor error object. It is not returned as a reply.
// Type, Code, and Status keep the fields the source protocol reported. Said is
// the original error object when the source gave one.
type WireError struct {
	Protocol Protocol
	Type     string
	Code     string
	Status   int
	Message  string
	Said     json.RawMessage
}

func (e *WireError) Error() string {
	if e.Type != "" {
		return fmt.Sprintf("aiconv: %s error: %s: %s", e.Protocol, e.Type, e.Message)
	}
	return fmt.Sprintf("aiconv: %s error: %s", e.Protocol, e.Message)
}

// RepresentError means the target protocol has nowhere to put a part and
// the caller asked not to substitute a note.
type RepresentError struct {
	Protocol Protocol
	Kind     Kind
	Reason   string
}

func (e *RepresentError) Error() string {
	return fmt.Sprintf("aiconv: %s cannot represent %s: %s", e.Protocol, e.Kind, e.Reason)
}

func newID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func fileNote(p Part, to Protocol, opt *Options) (string, error) {
	if opt.mediaError() {
		return "", &RepresentError{Protocol: to, Kind: p.Kind, Reason: "no file slot"}
	}
	return attachmentText(p), nil
}
