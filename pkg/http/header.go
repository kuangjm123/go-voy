// Package http defines the HTTP/1.1 data model, the HTTP filter interfaces and
// the stream context shared by the connection manager, router and filters.
//
// The API deliberately resembles envoy/http/filter.h. Filter iteration is
// synchronous in this phase because the connection manager buffers one
// request/response before invoking the chain. See docs/ARCHITECTURE.md for the
// planned streaming upgrade.
package http

import (
	"io"
	nethttp "net/http"
	"strings"
)

// HeaderMap is the canonical Go header map. Keys use MIME canonical form.
type HeaderMap = nethttp.Header

// Request is the decoded downstream request.
type Request struct {
	Method     string
	Scheme     string
	Host       string
	Path       string // path plus query, origin form
	Headers    HeaderMap
	Body       []byte
	Trailers   HeaderMap
	Protocol   string
	RemoteAddr string
}

// Response is the decoded upstream or locally generated response.
type Response struct {
	StatusCode int
	Headers    HeaderMap
	Body       []byte
	BodyStream io.ReadCloser
	Trailers   HeaderMap
}

var hopByHopHeaders = []string{
	"Connection",
	"Keep-Alive",
	"Proxy-Connection",
	"Proxy-Authenticate",
	"Proxy-Authorization",
	"Te",
	"Trailer",
	"Transfer-Encoding",
	"Upgrade",
}

// CloneHeader returns a deep copy.
func CloneHeader(h HeaderMap) HeaderMap {
	if h == nil {
		return make(HeaderMap)
	}
	out := make(HeaderMap, len(h))
	for k, vs := range h {
		out[k] = append([]string(nil), vs...)
	}
	return out
}

// RemoveHopByHop strips hop-by-hop headers. Headers named by the Connection
// header are removed as well.
func RemoveHopByHop(h HeaderMap) {
	for _, value := range h.Values("Connection") {
		for _, token := range strings.Split(value, ",") {
			if token = strings.TrimSpace(token); token != "" {
				h.Del(token)
			}
		}
	}
	for _, name := range hopByHopHeaders {
		h.Del(name)
	}
}
