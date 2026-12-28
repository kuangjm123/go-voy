// Package hcm implements the HTTP connection manager network filter. It owns
// HTTP/1.1 codec handling, per-request stream creation, HTTP filter iteration
// and response serialization. It maps to
// source/extensions/filters/network/http_connection_manager.
package hcm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go-voy/pkg/accesslog"
	"go-voy/pkg/buffer"
	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/network"
	"go-voy/pkg/stats"
	"go-voy/pkg/streaminfo"
)

var requestIDSeq atomic.Uint64

func nextRequestID() string {
	return fmt.Sprintf("%08x", requestIDSeq.Add(1))
}

// HCM is one connection's connection manager instance.
type HCM struct {
	network.PassThroughFilter

	cfg         Config
	callbacks   network.FilterCallbacks
	chain       *voyhttp.FilterChain
	sinks       []accesslog.Sink
	stats       *hcmStats
	trustedNets []*net.IPNet

	buf          []byte
	sentContinue bool
	closed       bool
}

// New creates a network filter factory.
func New(cfg Config, factories []voyhttp.FilterFactory, sinks []accesslog.Sink, registry *stats.Registry) network.FilterFactory {
	cfg.ApplyDefaults()
	chain := voyhttp.NewFilterChain(factories)
	trustedNets, _ := ParseCIDRs(cfg.TrustedProxies)
	return func(callbacks network.FilterCallbacks) network.Filter {
		return &HCM{
			cfg:         cfg,
			callbacks:   callbacks,
			chain:       chain,
			sinks:       sinks,
			stats:       newHCMStats(registry, cfg.StatPrefix),
			trustedNets: trustedNets,
		}
	}
}

// OnNewConnection implements network.ReadFilter.
func (h *HCM) OnNewConnection() network.FilterStatus {
	h.stats.cxTotal.Inc()
	h.stats.cxActive.Inc()
	setConnReadTimeout(h.callbacks.Connection(), h.cfg.IdleTimeout.Std())
	return network.Continue
}

// OnData consumes bytes and processes every complete request in the buffer.
func (h *HCM) OnData(data *buffer.Buffer, endStream bool) network.FilterStatus {
	if h.closed {
		return network.StopIteration
	}
	h.buf = append(h.buf, data.Bytes()...)
	conn := h.callbacks.Connection()

	for {
		req, consumed, needMore, err := parseRequestWithLimits(h.buf, h.cfg.MaxHeaderBytes, h.cfg.MaxRequestBytes)
		if err != nil {
			status := 400
			message := err.Error()
			if pe, ok := err.(*parseError); ok {
				status = pe.status
				message = pe.msg
			}
			h.writeSimple(status, message, nil, false, "HTTP/1.1")
			h.close()
			return network.StopIteration
		}
		if needMore {
			if endStream {
				if len(h.buf) > 0 {
					h.writeSimple(400, "incomplete request", nil, false, "HTTP/1.1")
				}
				h.close()
				return network.StopIteration
			}
			if !h.sentContinue && wants100Continue(h.buf) {
				h.sentContinue = true
				if err := h.callbacks.Write([]byte("HTTP/1.1 100 Continue\r\n\r\n")); err != nil {
					h.close()
					return network.StopIteration
				}
			}
			if len(h.buf) > 0 {
				setConnReadTimeout(conn, h.cfg.HeaderReadTimeout.Std())
			}
			return network.StopIteration
		}
		if consumed <= 0 {
			h.close()
			return network.StopIteration
		}
		h.buf = h.buf[consumed:]
		h.sentContinue = false

		// Clear read deadline while request executes; watchDownstreamClose manages
		// its own socket monitoring for active streams.
		setConnReadTimeout(conn, 0)
		keepAlive := h.handleRequest(req)
		if !keepAlive || h.closed {
			h.close()
			return network.StopIteration
		}
		setConnReadTimeout(conn, h.cfg.IdleTimeout.Std())
		if len(h.buf) == 0 {
			break
		}
	}

	if endStream {
		h.close()
	}
	return network.StopIteration
}

// OnDestroy implements network.Filter.
func (h *HCM) OnDestroy() {
	h.stats.cxActive.Dec()
}

func (h *HCM) handleRequest(req *voyhttp.Request) bool {
	h.stats.rqTotal.Inc()
	h.stats.rqActive.Inc()
	defer h.stats.rqActive.Dec()

	conn := h.callbacks.Connection()
	si := streaminfo.New()
	si.Protocol = req.Protocol
	si.Method = req.Method
	si.Path = req.Path
	si.Host = req.Host
	si.DownstreamRemote = conn.RemoteAddr().String()
	si.DownstreamLocal = conn.LocalAddr().String()
	si.BytesReceived = int64(len(req.Body))

	req.RemoteAddr = conn.RemoteAddr().String()
	SanitizeForwardedHeaders(req, req.RemoteAddr, h.trustedNets)
	requestID := req.Headers.Get("X-Request-Id")
	if requestID == "" {
		requestID = nextRequestID()
		req.Headers.Set("X-Request-Id", requestID)
	}
	si.RequestID = requestID
	h.stats.rxBytes.Add(uint64(len(req.Body)))

	if handled, corsResp := HandleCORS(req, h.cfg.CORS); handled {
		si.Finish()
		si.ResponseCode = corsResp.StatusCode
		si.BytesSent = int64(len(corsResp.Body))
		keepAlive := shouldKeepAlive(req) && !h.closed
		if h.cfg.ServerName != "" && corsResp.Headers.Get("Server") == "" {
			corsResp.Headers.Set("Server", h.cfg.ServerName)
		}
		written := h.writeResponse(corsResp, keepAlive, req.Method == "HEAD", req.Protocol)
		h.stats.txBytes.Add(uint64(written))
		h.stats.observeStatus(si.ResponseCode)
		return keepAlive && !h.closed
	}

	var filters []voyhttp.StreamFilter
	if h.cfg.DynamicPipeline != nil {
		host := req.Headers.Get("host")
		if host == "" {
			host = req.Headers.Get(":authority")
		}
		facs := h.cfg.DynamicPipeline.ResolveFactories(host, "", h.chain.Factories())
		filters = voyhttp.NewFilterChain(facs).NewFilters()
	} else {
		filters = h.chain.NewFilters()
	}
	defer voyhttp.DestroyFilters(filters)

	parentCtx := h.callbacks.Context()
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	streamCtx, streamCancel := context.WithCancel(parentCtx)
	stopWatch := h.watchDownstreamClose(conn, streamCancel)
	defer func() {
		stopWatch()
		streamCancel()
	}()

	var cfgSnap any
	if h.cfg.SnapshotLoader != nil {
		cfgSnap = h.cfg.SnapshotLoader()
	}
	ctx := &voyhttp.StreamContext{
		Context:        streamCtx,
		Request:        req,
		StreamInfo:     si,
		ConfigSnapshot: cfgSnap,
		Metadata:       make(voyhttp.Metadata),
	}
	defer ctx.ReleaseConfigSnapshot()

	voyhttp.RunDecode(ctx, filters)
	if ctx.Response != nil && ctx.Response.BodyStream != nil {
		return h.handleStreamingResponse(ctx, filters, req, si, streamCtx, streamCancel, stopWatch)
	}
	stopWatch()
	if ctx.Response == nil {
		ctx.SendLocalReply(500, "no response generated by filter chain")
	}
	voyhttp.RunEncode(ctx, filters)
	si.Finish()
	si.ResponseCode = ctx.Response.StatusCode
	si.BytesSent = int64(len(ctx.Response.Body))

	keepAlive := shouldKeepAlive(req) && !h.closed && streamCtx.Err() == nil
	if h.cfg.ServerName != "" && ctx.Response.Headers.Get("Server") == "" {
		ctx.Response.Headers.Set("Server", h.cfg.ServerName)
	}
	ApplyCORSHeaders(req, ctx.Response, h.cfg.CORS)
	written := 0
	if streamCtx.Err() == nil {
		written = h.writeResponse(ctx.Response, keepAlive, req.Method == "HEAD", req.Protocol)
	} else {
		h.close()
	}
	h.stats.txBytes.Add(uint64(written))
	h.stats.observeStatus(si.ResponseCode)
	h.stats.rqTime.Observe(float64(si.Duration.Microseconds()) / 1000.0)

	for _, sink := range h.sinks {
		sink.Log(si, req.Headers, ctx.Response.Headers)
	}
	return keepAlive && !h.closed
}

func (h *HCM) handleStreamingResponse(
	ctx *voyhttp.StreamContext,
	filters []voyhttp.StreamFilter,
	req *voyhttp.Request,
	si *streaminfo.StreamInfo,
	streamCtx context.Context,
	streamCancel context.CancelFunc,
	stopWatch func(),
) bool {
	defer func() {
		if ctx.Response != nil && ctx.Response.BodyStream != nil {
			_ = ctx.Response.BodyStream.Close()
		}
	}()

	if h.cfg.ServerName != "" && ctx.Response.Headers.Get("Server") == "" {
		ctx.Response.Headers.Set("Server", h.cfg.ServerName)
	}
	ApplyCORSHeaders(req, ctx.Response, h.cfg.CORS)
	for i := len(filters) - 1; i >= 0; i-- {
		if filters[i].EncodeHeaders(ctx, ctx.Response.Headers, false) == voyhttp.StopIterationHeaders {
			break
		}
	}

	keepAlive := shouldKeepAlive(req) && !h.closed && streamCtx.Err() == nil
	code := ctx.Response.StatusCode
	if code == 0 {
		code = 200
	}
	bodyAllowed := req.Method != "HEAD" && code != 204 && code != 304 && code >= 200
	hdrBytes := encodeResponseHeaders(ctx.Response, keepAlive, req.Method == "HEAD", req.Protocol, bodyAllowed)

	var (
		written        int
		bodyBytes      int64
		eofClean       bool
		streamAborted  bool
		clientCanceled bool
	)
	if streamCtx.Err() != nil {
		streamAborted = true
		clientCanceled = true
		keepAlive = false
	} else if err := h.callbacks.Write(hdrBytes); err != nil {
		streamCancel()
		streamAborted = true
		clientCanceled = true
		keepAlive = false
		h.close()
	} else {
		written += len(hdrBytes)
		if bodyAllowed {
			var chunkBuf [4096]byte
			for {
				n, readErr := ctx.Response.BodyStream.Read(chunkBuf[:])
				if n > 0 {
					chunk := append([]byte(nil), chunkBuf[:n]...)
					for i := len(filters) - 1; i >= 0; i-- {
						if transformer, ok := filters[i].(voyhttp.StreamBodyTransformer); ok {
							transformed, terr := transformer.TransformEncodeData(ctx, chunk, false)
							chunk = transformed
							if terr != nil {
								streamAborted = true
							}
						} else if filters[i].EncodeData(ctx, chunk, false) == voyhttp.StopIterationData {
							break
						}
					}
					if len(chunk) > 0 {
						var frame bytes.Buffer
						frame.WriteString(strconv.FormatInt(int64(len(chunk)), 16))
						frame.WriteString("\r\n")
						frame.Write(chunk)
						frame.WriteString("\r\n")
						if werr := h.callbacks.Write(frame.Bytes()); werr != nil {
							streamCancel()
							streamAborted = true
							clientCanceled = true
							keepAlive = false
							break
						}
						written += frame.Len()
						bodyBytes += int64(len(chunk))
					}
					if streamAborted {
						keepAlive = false
						break
					}
				}
				if readErr == io.EOF {
					eofClean = true
					break
				}
				if readErr != nil {
					streamAborted = true
					keepAlive = false
					if streamCtx.Err() != nil {
						clientCanceled = true
					}
					break
				}
			}
		} else {
			eofClean = true
		}
	}

	_ = ctx.Response.BodyStream.Close()

	if clientCanceled {
		si.FailureReason = "client_canceled"
	} else if streamAborted {
		si.FailureReason = "upstream_stream_error"
	}

	hasTrailers := len(ctx.Response.Trailers) > 0 && bodyAllowed && eofClean && !h.closed && streamCtx.Err() == nil
	var trailingChunks []byte
	for i := len(filters) - 1; i >= 0; i-- {
		if transformer, ok := filters[i].(voyhttp.StreamBodyTransformer); ok {
			out, terr := transformer.TransformEncodeData(ctx, trailingChunks, !hasTrailers)
			trailingChunks = out
			if terr != nil {
				streamAborted = true
			}
		} else if filters[i].EncodeData(ctx, nil, !hasTrailers) == voyhttp.StopIterationData {
			break
		}
	}

	if eofClean && bodyAllowed && !h.closed && streamCtx.Err() == nil {
		var tail bytes.Buffer
		if len(trailingChunks) > 0 {
			tail.WriteString(strconv.FormatInt(int64(len(trailingChunks)), 16))
			tail.WriteString("\r\n")
			tail.Write(trailingChunks)
			tail.WriteString("\r\n")
			bodyBytes += int64(len(trailingChunks))
		}
		tail.WriteString("0\r\n")
		if hasTrailers {
			for i := len(filters) - 1; i >= 0; i-- {
				if filters[i].EncodeTrailers(ctx, ctx.Response.Trailers) == voyhttp.StopIterationTrailers {
					break
				}
			}
			for key, values := range ctx.Response.Trailers {
				for _, value := range values {
					fmt.Fprintf(&tail, "%s: %s\r\n", key, value)
				}
			}
		}
		tail.WriteString("\r\n")
		if werr := h.callbacks.Write(tail.Bytes()); werr != nil {
			keepAlive = false
		} else {
			written += tail.Len()
		}
	}

	if streamAborted || !keepAlive {
		h.close()
	}
	stopWatch()

	si.Finish()
	si.ResponseCode = code
	si.BytesSent = bodyBytes
	h.stats.txBytes.Add(uint64(written))
	h.stats.observeStatus(si.ResponseCode)
	h.stats.rqTime.Observe(float64(si.Duration.Microseconds()) / 1000.0)

	for _, sink := range h.sinks {
		sink.Log(si, req.Headers, ctx.Response.Headers)
	}
	return keepAlive && !h.closed
}

type readDeadlineSetter interface {
	SetReadDeadline(t time.Time) error
}

// watchDownstreamClose runs a 1-byte background read while an upstream call is
// in flight so a downstream TCP disconnect cancels streamCtx immediately. Any
// pipelined byte received before stopWatch is appended to h.buf in order.
func (h *HCM) watchDownstreamClose(conn network.Connection, cancel context.CancelFunc) func() {
	setter, ok := conn.(readDeadlineSetter)
	if !ok {
		return func() {}
	}

	done := make(chan struct{})
	var (
		readN int
		one   [1]byte
	)
	go func() {
		defer close(done)
		n, err := conn.Read(one[:])
		if n > 0 {
			readN = n
			return
		}
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				return
			}
			cancel()
		}
	}()

	var stopOnce sync.Once
	return func() {
		stopOnce.Do(func() {
			_ = setter.SetReadDeadline(time.Now())
			<-done
			_ = setter.SetReadDeadline(time.Time{})
			if readN > 0 {
				h.buf = append(h.buf, one[:readN]...)
			}
		})
	}
}

func (h *HCM) writeSimple(status int, body string, headers voyhttp.HeaderMap, keepAlive bool, version string) {
	if headers == nil {
		headers = make(voyhttp.HeaderMap)
	}
	headers.Set("Content-Type", "text/plain; charset=utf-8")
	resp := &voyhttp.Response{StatusCode: status, Headers: headers, Body: []byte(body)}
	_ = h.writeResponse(resp, keepAlive, false, version)
}

func (h *HCM) writeResponse(resp *voyhttp.Response, keepAlive, head bool, version string) int {
	data := encodeResponse(resp, keepAlive, head, version)
	if err := h.callbacks.Write(data); err != nil {
		h.close()
		return 0
	}
	return len(data)
}

func wants100Continue(buf []byte) bool {
	end := bytes.Index(buf, []byte("\r\n\r\n"))
	if end <= 0 {
		return false
	}
	head := strings.ToLower(string(buf[:end]))
	return strings.Contains(head, "\r\nexpect:") && strings.Contains(head, "100-continue")
}

func (h *HCM) close() {
	if h.closed {
		return
	}
	h.closed = true
	_ = h.callbacks.Close()
}

func shouldKeepAlive(req *voyhttp.Request) bool {
	connection := strings.ToLower(req.Headers.Get("Connection"))
	if req.Protocol == "HTTP/1.0" {
		return strings.Contains(connection, "keep-alive")
	}
	return !strings.Contains(connection, "close")
}
