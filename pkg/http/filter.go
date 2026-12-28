package http

import (
	"context"
	"time"

	"go-voy/pkg/streaminfo"
)

// FilterHeadersStatus controls header iteration.
type FilterHeadersStatus int

const (
	// ContinueHeaders invokes the next filter.
	ContinueHeaders FilterHeadersStatus = iota
	// StopIterationHeaders stops header iteration.
	StopIterationHeaders
)

// FilterDataStatus controls body iteration.
type FilterDataStatus int

const (
	// ContinueData invokes the next filter.
	ContinueData FilterDataStatus = iota
	// StopIterationData stops body iteration.
	StopIterationData
)

// FilterTrailersStatus controls trailer iteration.
type FilterTrailersStatus int

const (
	// ContinueTrailers invokes the next filter.
	ContinueTrailers FilterTrailersStatus = iota
	// StopIterationTrailers stops trailer iteration.
	StopIterationTrailers
)

// StreamFilter is the per-stream HTTP filter interface. Decode* runs on the
// request path in chain order; Encode* runs on the response path in reverse
// order, matching Envoy.
type StreamFilter interface {
	DecodeHeaders(ctx *StreamContext, headers HeaderMap, endStream bool) FilterHeadersStatus
	DecodeData(ctx *StreamContext, data []byte, endStream bool) FilterDataStatus
	DecodeTrailers(ctx *StreamContext, trailers HeaderMap) FilterTrailersStatus

	EncodeHeaders(ctx *StreamContext, headers HeaderMap, endStream bool) FilterHeadersStatus
	EncodeData(ctx *StreamContext, data []byte, endStream bool) FilterDataStatus
	EncodeTrailers(ctx *StreamContext, trailers HeaderMap) FilterTrailersStatus

	OnDestroy()
}

// StreamBodyTransformer may be implemented by a StreamFilter to rewrite
// incremental response body chunks before HTTP/1.1 or HTTP/2 framing writes
// them to the downstream connection.
type StreamBodyTransformer interface {
	TransformEncodeData(ctx *StreamContext, data []byte, endStream bool) ([]byte, error)
}

// FilterFactory creates a filter instance for one stream.
type FilterFactory func() StreamFilter

// PassThroughFilter provides no-op implementations for filters that only care
// about one side of the stream.
type PassThroughFilter struct{}

// DecodeHeaders implements StreamFilter.
func (PassThroughFilter) DecodeHeaders(*StreamContext, HeaderMap, bool) FilterHeadersStatus {
	return ContinueHeaders
}

// DecodeData implements StreamFilter.
func (PassThroughFilter) DecodeData(*StreamContext, []byte, bool) FilterDataStatus {
	return ContinueData
}

// DecodeTrailers implements StreamFilter.
func (PassThroughFilter) DecodeTrailers(*StreamContext, HeaderMap) FilterTrailersStatus {
	return ContinueTrailers
}

// EncodeHeaders implements StreamFilter.
func (PassThroughFilter) EncodeHeaders(*StreamContext, HeaderMap, bool) FilterHeadersStatus {
	return ContinueHeaders
}

// EncodeData implements StreamFilter.
func (PassThroughFilter) EncodeData(*StreamContext, []byte, bool) FilterDataStatus {
	return ContinueData
}

// EncodeTrailers implements StreamFilter.
func (PassThroughFilter) EncodeTrailers(*StreamContext, HeaderMap) FilterTrailersStatus {
	return ContinueTrailers
}

// OnDestroy implements StreamFilter.
func (PassThroughFilter) OnDestroy() {}

// RouteMeta is the routing decision exposed to filters and access logs. It is
// intentionally decoupled from router.Route to avoid an import cycle.
type RouteMeta struct {
	RouteName   string
	VirtualHost string
	Cluster     string
	Timeout     time.Duration
}

// Metadata is a per stream key/value bag for filter state.
type Metadata map[string]any

// StreamContext is the per request state passed through the HTTP filter chain.
type StreamContext struct {
	Context        context.Context
	Request        *Request
	Response       *Response
	StreamInfo     *streaminfo.StreamInfo
	RouteMeta      *RouteMeta
	Route          any
	ConfigSnapshot any
	Metadata       Metadata
}

// ReleaseConfigSnapshot clears the per-request immutable config snapshot once
// routing/auth/pool decisions finish so long-lived streaming responses never
// retain historical snapshot tables in memory.
func (c *StreamContext) ReleaseConfigSnapshot() {
	if c != nil {
		c.ConfigSnapshot = nil
	}
}

// RequestContext returns the stream's cancelable context, defaulting to
// context.Background() when unset (such as in direct unit tests).
func (c *StreamContext) RequestContext() context.Context {
	if c != nil && c.Context != nil {
		return c.Context
	}
	return context.Background()
}

// SendLocalReply generates a response without contacting an upstream.
func (c *StreamContext) SendLocalReply(statusCode int, body string) {
	headers := make(HeaderMap)
	headers.Set("Content-Type", "text/plain; charset=utf-8")
	c.Response = &Response{
		StatusCode: statusCode,
		Headers:    headers,
		Body:       []byte(body),
	}
}

// SendLocalReplyWithHeaders generates a structured local response (e.g. OpenAI
// JSON error payloads with custom headers).
func (c *StreamContext) SendLocalReplyWithHeaders(statusCode int, contentType string, body []byte, extra HeaderMap) {
	headers := make(HeaderMap)
	for k, vals := range extra {
		headers[k] = append([]string(nil), vals...)
	}
	if contentType != "" {
		headers.Set("Content-Type", contentType)
	}
	c.Response = &Response{
		StatusCode: statusCode,
		Headers:    headers,
		Body:       append([]byte(nil), body...),
	}
}

// HasResponse reports whether a response has been produced.
func (c *StreamContext) HasResponse() bool { return c.Response != nil }

// FilterChain holds the stream filter factories for one HTTP connection
// manager.
type FilterChain struct {
	factories []FilterFactory
}

// NewFilterChain creates a chain.
func NewFilterChain(factories []FilterFactory) *FilterChain {
	return &FilterChain{factories: append([]FilterFactory(nil), factories...)}
}

// Factories returns a copy of the chain's base FilterFactories.
func (c *FilterChain) Factories() []FilterFactory {
	return append([]FilterFactory(nil), c.factories...)
}

// NewFilters instantiates one filter per stream.
func (c *FilterChain) NewFilters() []StreamFilter {
	out := make([]StreamFilter, 0, len(c.factories))
	for _, factory := range c.factories {
		if factory == nil {
			continue
		}
		if f := factory(); f != nil {
			out = append(out, f)
		}
	}
	return out
}

// RunDecode drives the request side of the chain.
func RunDecode(ctx *StreamContext, filters []StreamFilter) {
	if ctx.Request == nil {
		return
	}
	hasBody := len(ctx.Request.Body) > 0
	hasTrailers := len(ctx.Request.Trailers) > 0
	endStream := !hasBody

	for _, f := range filters {
		if f.DecodeHeaders(ctx, ctx.Request.Headers, endStream) == StopIterationHeaders || ctx.Response != nil {
			return
		}
	}
	if hasBody {
		for _, f := range filters {
			if f.DecodeData(ctx, ctx.Request.Body, !hasTrailers) == StopIterationData || ctx.Response != nil {
				return
			}
		}
	}
	if hasTrailers {
		for _, f := range filters {
			if f.DecodeTrailers(ctx, ctx.Request.Trailers) == StopIterationTrailers || ctx.Response != nil {
				return
			}
		}
	}
}

// RunEncode drives the response side of the chain in reverse order.
func RunEncode(ctx *StreamContext, filters []StreamFilter) {
	if ctx.Response == nil {
		return
	}
	body := ctx.Response.Body
	hasTrailers := len(ctx.Response.Trailers) > 0
	endStream := len(body) == 0

	for i := len(filters) - 1; i >= 0; i-- {
		if filters[i].EncodeHeaders(ctx, ctx.Response.Headers, endStream) == StopIterationHeaders {
			return
		}
	}
	if len(body) > 0 {
		for i := len(filters) - 1; i >= 0; i-- {
			if filters[i].EncodeData(ctx, body, !hasTrailers) == StopIterationData {
				return
			}
		}
	}
	if hasTrailers {
		for i := len(filters) - 1; i >= 0; i-- {
			if filters[i].EncodeTrailers(ctx, ctx.Response.Trailers) == StopIterationTrailers {
				return
			}
		}
	}
}

// DestroyFilters calls OnDestroy in reverse order.
func DestroyFilters(filters []StreamFilter) {
	for i := len(filters) - 1; i >= 0; i-- {
		filters[i].OnDestroy()
	}
}
