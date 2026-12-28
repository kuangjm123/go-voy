// Package h2 adapts downstream HTTP/2 connections (negotiated via TLS ALPN
// "h2") into the shared HTTP FilterChain (go_voy.filters.http.aigw + router).
package h2

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	nethttp "net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/net/http2"

	"go-voy/pkg/accesslog"
	"go-voy/pkg/hcm"
	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/stats"
	"go-voy/pkg/streaminfo"
)

var h2ReqIDSeq atomic.Uint64

func nextH2RequestID() string {
	return fmt.Sprintf("h2-%08x", h2ReqIDSeq.Add(1))
}

// Config configures an HTTP/2 ingress adapter sharing filter factories with HCM.
type Config struct {
	StatPrefix        string
	ServerName        string
	RequestTimeout    time.Duration
	HeaderReadTimeout time.Duration
	IdleTimeout       time.Duration
	MaxRequestBytes   int
	TrustedProxies    []string
	CORS              *hcm.CORSConfig
	Factories         []voyhttp.FilterFactory
	SnapshotLoader    func() any
	Sinks             []accesslog.Sink
	Registry          *stats.Registry
}

type h2Stats struct {
	rqTotal  *stats.Counter
	rqActive *stats.Gauge
	rq2xx    *stats.Counter
	rq4xx    *stats.Counter
	rq5xx    *stats.Counter
	rqTime   *stats.Histogram
	rxBytes  *stats.Counter
	txBytes  *stats.Counter
}

func newH2Stats(reg *stats.Registry, prefix string) *h2Stats {
	if prefix == "" {
		prefix = "ingress_http"
	}
	scope := reg.Scope("http." + prefix + ".")
	return &h2Stats{
		rqTotal:  scope.Counter("downstream_rq_total"),
		rqActive: scope.Gauge("downstream_rq_active"),
		rq2xx:    scope.Counter("downstream_rq_2xx"),
		rq4xx:    scope.Counter("downstream_rq_4xx"),
		rq5xx:    scope.Counter("downstream_rq_5xx"),
		rqTime:   scope.Histogram("downstream_rq_time"),
		rxBytes:  scope.Counter("downstream_rq_rx_bytes"),
		txBytes:  scope.Counter("downstream_rq_tx_bytes"),
	}
}

func (s *h2Stats) observeStatus(code int) {
	switch {
	case code >= 200 && code < 300:
		s.rq2xx.Inc()
	case code >= 400 && code < 500:
		s.rq4xx.Inc()
	case code >= 500:
		s.rq5xx.Inc()
	}
}

// Server serves ALPN-negotiated "h2" connections using net/http + x/net/http2 so
// concurrent streams, RST_STREAM cancellation, and GOAWAY shutdown work natively.
type Server struct {
	cfg         Config
	chain       *voyhttp.FilterChain
	trustedNets []*net.IPNet
	stats       *h2Stats
	chLn        *chanListener
	httpSrv     *nethttp.Server
	baseCancel  context.CancelFunc

	connMu   sync.Mutex
	connDone map[net.Conn]chan struct{}
}

// New constructs and starts an HTTP/2 ingress Server fed via ServeConn.
func New(cfg Config) (*Server, error) {
	if cfg.MaxRequestBytes <= 0 {
		cfg.MaxRequestBytes = 1024 * 1024
	}
	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = 60 * time.Second
	}
	if cfg.HeaderReadTimeout <= 0 {
		cfg.HeaderReadTimeout = 10 * time.Second
	}
	trustedNets, err := hcm.ParseCIDRs(cfg.TrustedProxies)
	if err != nil {
		return nil, err
	}
	baseCtx, cancel := context.WithCancel(context.Background())
	s := &Server{
		cfg:         cfg,
		chain:       voyhttp.NewFilterChain(cfg.Factories),
		trustedNets: trustedNets,
		stats:       newH2Stats(cfg.Registry, cfg.StatPrefix),
		chLn:        newChanListener(),
		baseCancel:  cancel,
		connDone:    make(map[net.Conn]chan struct{}),
	}
	s.httpSrv = &nethttp.Server{
		Handler:           s,
		ReadHeaderTimeout: cfg.HeaderReadTimeout,
		IdleTimeout:       cfg.IdleTimeout,
		BaseContext:       func(net.Listener) context.Context { return baseCtx },
		ConnState: func(c net.Conn, st nethttp.ConnState) {
			if st == nethttp.StateClosed {
				s.markConnDone(c)
			}
		},
	}
	h2Cfg := &http2.Server{
		IdleTimeout: cfg.IdleTimeout,
	}
	if err := http2.ConfigureServer(s.httpSrv, h2Cfg); err != nil {
		cancel()
		return nil, fmt.Errorf("configure http2 server: %w", err)
	}
	if origNextProto := s.httpSrv.TLSNextProto["h2"]; origNextProto != nil {
		s.httpSrv.TLSNextProto["h2"] = func(srv *nethttp.Server, c *tls.Conn, h nethttp.Handler) {
			defer s.markConnDone(c)
			origNextProto(srv, c, h)
		}
	}
	go func() {
		_ = s.httpSrv.Serve(s.chLn)
	}()
	return s, nil
}

func (s *Server) markConnDone(c net.Conn) {
	s.connMu.Lock()
	ch := s.connDone[c]
	delete(s.connDone, c)
	s.connMu.Unlock()
	if ch != nil {
		close(ch)
	}
}

// ServeConn hands a TLS connection negotiated for "h2" to the HTTP/2 server and
// blocks until that connection is closed.
func (s *Server) ServeConn(conn net.Conn) {
	done := make(chan struct{})
	s.connMu.Lock()
	s.connDone[conn] = done
	s.connMu.Unlock()
	if !s.chLn.push(conn) {
		s.markConnDone(conn)
		_ = conn.Close()
		return
	}
	<-done
}

func (s *Server) drainPendingConns() {
	for {
		select {
		case c := <-s.chLn.ch:
			if c != nil {
				_ = c.Close()
				s.markConnDone(c)
			}
		default:
			return
		}
	}
}

// Shutdown sends GOAWAY to active H2 connections and waits up to ctx deadline.
func (s *Server) Shutdown(ctx context.Context) error {
	_ = s.chLn.Close()
	s.drainPendingConns()
	err := s.httpSrv.Shutdown(ctx)
	s.baseCancel()
	return err
}

// Close immediately closes all tracked HTTP/2 connections.
func (s *Server) Close() error {
	_ = s.chLn.Close()
	s.drainPendingConns()
	err := s.httpSrv.Close()
	s.baseCancel()
	return err
}

// ServeHTTP adapts each HTTP/2 stream into the shared voyhttp.FilterChain.
func (s *Server) ServeHTTP(w nethttp.ResponseWriter, r *nethttp.Request) {
	s.stats.rqTotal.Inc()
	s.stats.rqActive.Inc()
	defer s.stats.rqActive.Dec()

	limited := io.LimitReader(r.Body, int64(s.cfg.MaxRequestBytes)+1)
	body, err := io.ReadAll(limited)
	_ = r.Body.Close()
	if err != nil {
		nethttp.Error(w, "failed to read request body", nethttp.StatusBadRequest)
		return
	}
	if len(body) > s.cfg.MaxRequestBytes {
		nethttp.Error(w, "request entity too large", nethttp.StatusRequestEntityTooLarge)
		return
	}

	headers := make(voyhttp.HeaderMap)
	for k, vals := range r.Header {
		headers[k] = append([]string(nil), vals...)
	}
	path := r.URL.RequestURI()
	if path == "" {
		path = "/"
	}
	req := &voyhttp.Request{
		Method:     r.Method,
		Path:       path,
		Protocol:   "HTTP/2.0",
		Host:       r.Host,
		RemoteAddr: r.RemoteAddr,
		Headers:    headers,
		Body:       body,
	}
	hcm.SanitizeForwardedHeaders(req, r.RemoteAddr, s.trustedNets)
	reqID := req.Headers.Get("X-Request-Id")
	if reqID == "" {
		reqID = nextH2RequestID()
		req.Headers.Set("X-Request-Id", reqID)
	}

	si := streaminfo.New()
	si.Protocol = req.Protocol
	si.Method = req.Method
	si.Path = req.Path
	si.Host = req.Host
	si.DownstreamRemote = r.RemoteAddr
	si.RequestID = reqID
	si.BytesReceived = int64(len(body))
	s.stats.rxBytes.Add(uint64(len(body)))

	if handled, corsResp := hcm.HandleCORS(req, s.cfg.CORS); handled {
		s.writeStaticResponse(w, req, corsResp, si)
		return
	}

	filters := s.chain.NewFilters()
	defer voyhttp.DestroyFilters(filters)

	var cfgSnap any
	if s.cfg.SnapshotLoader != nil {
		cfgSnap = s.cfg.SnapshotLoader()
	}
	ctx := &voyhttp.StreamContext{
		Context:        r.Context(),
		Request:        req,
		StreamInfo:     si,
		ConfigSnapshot: cfgSnap,
		Metadata:       make(voyhttp.Metadata),
	}
	defer ctx.ReleaseConfigSnapshot()
	voyhttp.RunDecode(ctx, filters)

	if ctx.Response != nil && ctx.Response.BodyStream != nil {
		s.serveStreamingResponse(w, r, ctx, filters, si)
		return
	}
	if ctx.Response == nil {
		ctx.SendLocalReply(nethttp.StatusInternalServerError, "no response generated by filter chain")
	}
	voyhttp.RunEncode(ctx, filters)
	s.writeStaticResponse(w, req, ctx.Response, si)
}

func (s *Server) writeStaticResponse(w nethttp.ResponseWriter, req *voyhttp.Request, resp *voyhttp.Response, si *streaminfo.StreamInfo) {
	if s.cfg.ServerName != "" && resp.Headers.Get("Server") == "" {
		resp.Headers.Set("Server", s.cfg.ServerName)
	}
	hcm.ApplyCORSHeaders(req, resp, s.cfg.CORS)

	code := resp.StatusCode
	if code == 0 {
		code = nethttp.StatusOK
	}
	copyHeaders(w.Header(), resp.Headers)
	w.WriteHeader(code)
	written := 0
	if req.Method != nethttp.MethodHead && len(resp.Body) > 0 {
		n, _ := w.Write(resp.Body)
		written = n
	}

	si.Finish()
	si.ResponseCode = code
	si.BytesSent = int64(written)
	s.stats.txBytes.Add(uint64(written))
	s.stats.observeStatus(code)
	s.stats.rqTime.Observe(float64(si.Duration.Microseconds()) / 1000.0)
	for _, sink := range s.cfg.Sinks {
		sink.Log(si, req.Headers, resp.Headers)
	}
}

func (s *Server) serveStreamingResponse(
	w nethttp.ResponseWriter,
	r *nethttp.Request,
	ctx *voyhttp.StreamContext,
	filters []voyhttp.StreamFilter,
	si *streaminfo.StreamInfo,
) {
	defer func() {
		if ctx.Response != nil && ctx.Response.BodyStream != nil {
			_ = ctx.Response.BodyStream.Close()
		}
	}()

	if s.cfg.ServerName != "" && ctx.Response.Headers.Get("Server") == "" {
		ctx.Response.Headers.Set("Server", s.cfg.ServerName)
	}
	hcm.ApplyCORSHeaders(ctx.Request, ctx.Response, s.cfg.CORS)
	for i := len(filters) - 1; i >= 0; i-- {
		if filters[i].EncodeHeaders(ctx, ctx.Response.Headers, false) == voyhttp.StopIterationHeaders {
			break
		}
	}

	code := ctx.Response.StatusCode
	if code == 0 {
		code = nethttp.StatusOK
	}
	copyHeaders(w.Header(), ctx.Response.Headers)
	w.Header().Del("Content-Length")
	w.WriteHeader(code)

	flusher, canFlush := w.(nethttp.Flusher)
	if canFlush {
		flusher.Flush()
	}

	var (
		bodyBytes      int64
		eofClean       bool
		streamAborted  bool
		clientCanceled bool
	)
	bodyAllowed := r.Method != nethttp.MethodHead && code != nethttp.StatusNoContent && code != nethttp.StatusNotModified && code >= 200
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
					nw, werr := w.Write(chunk)
					bodyBytes += int64(nw)
					if canFlush {
						flusher.Flush()
					}
					if werr != nil {
						streamAborted = true
						clientCanceled = true
						break
					}
				}
				if streamAborted {
					break
				}
			}
			if readErr == io.EOF {
				eofClean = true
				break
			}
			if readErr != nil {
				streamAborted = true
				if r.Context().Err() != nil {
					clientCanceled = true
				}
				break
			}
		}
	} else {
		eofClean = true
	}

	_ = ctx.Response.BodyStream.Close()
	if clientCanceled || r.Context().Err() != nil {
		si.FailureReason = "client_canceled"
	} else if streamAborted {
		si.FailureReason = "upstream_stream_error"
	}

	var trailing []byte
	for i := len(filters) - 1; i >= 0; i-- {
		if transformer, ok := filters[i].(voyhttp.StreamBodyTransformer); ok {
			out, terr := transformer.TransformEncodeData(ctx, trailing, true)
			trailing = out
			if terr != nil {
				streamAborted = true
			}
		} else if filters[i].EncodeData(ctx, nil, true) == voyhttp.StopIterationData {
			break
		}
	}
	if eofClean && bodyAllowed && r.Context().Err() == nil && len(trailing) > 0 {
		nw, _ := w.Write(trailing)
		bodyBytes += int64(nw)
		if canFlush {
			flusher.Flush()
		}
	}

	si.Finish()
	si.ResponseCode = code
	si.BytesSent = bodyBytes
	s.stats.txBytes.Add(uint64(bodyBytes))
	s.stats.observeStatus(code)
	s.stats.rqTime.Observe(float64(si.Duration.Microseconds()) / 1000.0)
	for _, sink := range s.cfg.Sinks {
		sink.Log(si, ctx.Request.Headers, ctx.Response.Headers)
	}
}

func copyHeaders(dst nethttp.Header, src voyhttp.HeaderMap) {
	for k, vals := range src {
		if strings.EqualFold(k, "Transfer-Encoding") || strings.EqualFold(k, "Connection") || strings.EqualFold(k, "Keep-Alive") {
			continue
		}
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
}

type chanListener struct {
	ch        chan net.Conn
	closeOnce sync.Once
	closed    chan struct{}
}

func newChanListener() *chanListener {
	return &chanListener{
		ch:     make(chan net.Conn, 64),
		closed: make(chan struct{}),
	}
}

func (l *chanListener) push(c net.Conn) bool {
	select {
	case <-l.closed:
		return false
	default:
	}
	select {
	case l.ch <- c:
		return true
	case <-l.closed:
		return false
	}
}

func (l *chanListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.ch:
		return c, nil
	case <-l.closed:
		return nil, errors.New("h2 listener closed")
	}
}

func (l *chanListener) Close() error {
	l.closeOnce.Do(func() { close(l.closed) })
	return nil
}

func (l *chanListener) Addr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)}
}
