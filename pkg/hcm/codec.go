package hcm

import (
	"bytes"
	"fmt"
	nethttp "net/http"
	"net/textproto"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	voyhttp "go-voy/pkg/http"
)

type parseError struct {
	status int
	msg    string
}

func (e *parseError) Error() string { return e.msg }

func parseErr(status int, format string, args ...any) *parseError {
	return &parseError{status: status, msg: fmt.Sprintf(format, args...)}
}

// parseRequest decodes one complete HTTP/1.x request from data. needMore is
// true when the header block or body is incomplete. consumed counts bytes
// belonging to the request, including headers, body and chunk framing.
func parseRequest(data []byte, maxBytes int) (req *voyhttp.Request, consumed int, needMore bool, err error) {
	return parseRequestWithLimits(data, maxBytes, maxBytes)
}

func parseRequestWithLimits(data []byte, maxHeaderBytes, maxBodyBytes int) (req *voyhttp.Request, consumed int, needMore bool, err error) {
	if maxHeaderBytes <= 0 {
		maxHeaderBytes = 64 * 1024
	}
	if maxBodyBytes <= 0 {
		maxBodyBytes = 1024 * 1024
	}
	if len(data) == 0 {
		return nil, 0, true, nil
	}

	headerEnd := bytes.Index(data, []byte("\r\n\r\n"))
	if headerEnd < 0 {
		if len(data) > maxHeaderBytes {
			return nil, 0, false, parseErr(431, "request headers too large")
		}
		return nil, 0, true, nil
	}
	headerLen := headerEnd + 4
	if headerLen > maxHeaderBytes {
		return nil, 0, false, parseErr(431, "request headers too large")
	}

	lines := bytes.Split(data[:headerEnd], []byte("\r\n"))
	if len(lines) == 0 || len(lines[0]) == 0 {
		return nil, 0, false, parseErr(400, "empty request line")
	}
	parts := bytes.SplitN(lines[0], []byte(" "), 3)
	if len(parts) != 3 {
		return nil, 0, false, parseErr(400, "malformed request line")
	}
	method := string(parts[0])
	target := string(parts[1])
	version := string(parts[2])
	if method == "" || target == "" {
		return nil, 0, false, parseErr(400, "malformed request line")
	}
	if version != "HTTP/1.1" && version != "HTTP/1.0" {
		return nil, 0, false, parseErr(505, "unsupported HTTP version")
	}

	headers := make(voyhttp.HeaderMap, len(lines)-1)
	for _, line := range lines[1:] {
		if len(line) == 0 {
			continue
		}
		if line[0] == ' ' || line[0] == '\t' {
			return nil, 0, false, parseErr(400, "obsolete header folding is not supported")
		}
		colon := bytes.IndexByte(line, ':')
		if colon <= 0 {
			return nil, 0, false, parseErr(400, "malformed header")
		}
		name := textproto.CanonicalMIMEHeaderKey(strings.TrimSpace(string(line[:colon])))
		if name == "" {
			return nil, 0, false, parseErr(400, "malformed header name")
		}
		value := strings.TrimSpace(string(line[colon+1:]))
		headers.Add(name, value)
	}

	scheme := "http"
	host := headers.Get("Host")
	path := target
	if strings.HasPrefix(target, "http://") || strings.HasPrefix(target, "https://") {
		u, uerr := url.Parse(target)
		if uerr != nil {
			return nil, 0, false, parseErr(400, "malformed absolute URI")
		}
		scheme = u.Scheme
		host = u.Host
		path = u.RequestURI()
	}
	if path == "" {
		path = "/"
	}
	if version == "HTTP/1.1" && host == "" {
		return nil, 0, false, parseErr(400, "missing Host header")
	}

	chunked := false
	for _, value := range headers.Values("Transfer-Encoding") {
		if strings.Contains(strings.ToLower(value), "chunked") {
			chunked = true
		}
	}
	contentLength := int64(0)
	if rawValues := headers.Values("Content-Length"); len(rawValues) > 0 {
		seen := false
		for _, raw := range rawValues {
			for _, part := range strings.Split(raw, ",") {
				n, convErr := strconv.ParseInt(strings.TrimSpace(part), 10, 64)
				if convErr != nil || n < 0 {
					return nil, 0, false, parseErr(400, "invalid Content-Length")
				}
				if seen && n != contentLength {
					return nil, 0, false, parseErr(400, "conflicting Content-Length values")
				}
				contentLength = n
				seen = true
			}
		}
	}
	if chunked && len(headers.Values("Content-Length")) > 0 {
		return nil, 0, false, parseErr(400, "both Transfer-Encoding and Content-Length present")
	}

	var body []byte
	var trailers voyhttp.HeaderMap
	if chunked {
		var chunkedConsumed int
		var more bool
		body, trailers, chunkedConsumed, more, err = decodeChunked(data[headerLen:], maxBodyBytes)
		if err != nil {
			return nil, 0, false, err
		}
		if more {
			return nil, 0, true, nil
		}
		consumed = headerLen + chunkedConsumed
	} else {
		if contentLength > int64(maxBodyBytes) {
			return nil, 0, false, parseErr(413, "request body too large")
		}
		if int64(len(data)-headerLen) < contentLength {
			return nil, 0, true, nil
		}
		consumed = headerLen + int(contentLength)
		body = append([]byte(nil), data[headerLen:consumed]...)
	}
	if len(body) > maxBodyBytes {
		return nil, 0, false, parseErr(413, "request body too large")
	}

	return &voyhttp.Request{
		Method:     method,
		Scheme:     scheme,
		Host:       host,
		Path:       path,
		Headers:    headers,
		Body:       body,
		Trailers:   trailers,
		Protocol:   version,
		RemoteAddr: "",
	}, consumed, false, nil
}

// decodeChunked decodes a chunked body and trailers. consumed is relative to
// the start of the first chunk.
func decodeChunked(data []byte, maxBytes int) (body []byte, trailers voyhttp.HeaderMap, consumed int, needMore bool, err error) {
	const maxChunkLineBytes = 8192
	pos := 0
	for {
		lineEnd := bytes.Index(data[pos:], []byte("\r\n"))
		if lineEnd < 0 {
			if len(data)-pos > maxChunkLineBytes {
				return nil, nil, 0, false, parseErr(400, "chunk header too large")
			}
			return nil, nil, 0, true, nil
		}
		if lineEnd > maxChunkLineBytes {
			return nil, nil, 0, false, parseErr(400, "chunk header too large")
		}
		line := string(data[pos : pos+lineEnd])
		if semicolon := strings.IndexByte(line, ';'); semicolon >= 0 {
			line = line[:semicolon]
		}
		size, convErr := strconv.ParseInt(strings.TrimSpace(line), 16, 64)
		if convErr != nil || size < 0 {
			return nil, nil, 0, false, parseErr(400, "invalid chunk size")
		}
		pos += lineEnd + 2

		if size == 0 {
			trailers = make(voyhttp.HeaderMap)
			for {
				trailerEnd := bytes.Index(data[pos:], []byte("\r\n"))
				if trailerEnd < 0 {
					if len(data)-pos > maxChunkLineBytes {
						return nil, nil, 0, false, parseErr(400, "chunk trailer too large")
					}
					return nil, nil, 0, true, nil
				}
				if trailerEnd > maxChunkLineBytes {
					return nil, nil, 0, false, parseErr(400, "chunk trailer too large")
				}
				if trailerEnd == 0 {
					pos += 2
					return body, trailers, pos, false, nil
				}
				trailerLine := data[pos : pos+trailerEnd]
				colon := bytes.IndexByte(trailerLine, ':')
				if colon <= 0 {
					return nil, nil, 0, false, parseErr(400, "malformed trailer")
				}
				name := textproto.CanonicalMIMEHeaderKey(strings.TrimSpace(string(trailerLine[:colon])))
				value := strings.TrimSpace(string(trailerLine[colon+1:]))
				trailers.Add(name, value)
				pos += trailerEnd + 2
			}
		}

		if size > int64(maxBytes) || int64(len(body))+size > int64(maxBytes) {
			return nil, nil, 0, false, parseErr(413, "request body too large")
		}
		if int64(len(data)-pos) < size+2 {
			return nil, nil, 0, true, nil
		}
		body = append(body, data[pos:pos+int(size)]...)
		pos += int(size)
		if data[pos] != '\r' || data[pos+1] != '\n' {
			return nil, nil, 0, false, parseErr(400, "malformed chunk terminator")
		}
		pos += 2
	}
}

// encodeResponseHeaders serializes the status line and headers for either a
// chunked stream or a fixed-length buffered response.
func encodeResponseHeaders(resp *voyhttp.Response, keepAlive, head bool, version string, chunked bool) []byte {
	if resp == nil {
		resp = &voyhttp.Response{StatusCode: 500}
	}
	if version != "HTTP/1.0" {
		version = "HTTP/1.1"
	}
	code := resp.StatusCode
	if code == 0 {
		code = 200
	}

	var b bytes.Buffer
	fmt.Fprintf(&b, "%s %d %s\r\n", version, code, nethttp.StatusText(code))

	headers := voyhttp.CloneHeader(resp.Headers)
	voyhttp.RemoveHopByHop(headers)
	if headers.Get("Date") == "" {
		headers.Set("Date", time.Now().UTC().Format(nethttp.TimeFormat))
	}
	if headers.Get("Server") == "" {
		headers.Set("Server", "go-voy")
	}

	bodyAllowed := !head && code != 204 && code != 304 && code >= 200
	if chunked && bodyAllowed {
		headers.Set("Transfer-Encoding", "chunked")
		headers.Del("Content-Length")
	} else if !chunked {
		headers.Set("Content-Length", strconv.Itoa(len(resp.Body)))
	} else {
		headers.Set("Content-Length", "0")
	}
	if keepAlive {
		if version == "HTTP/1.0" {
			headers.Set("Connection", "keep-alive")
		}
	} else {
		headers.Set("Connection", "close")
	}

	keys := make([]string, 0, len(headers))
	for key := range headers {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		for _, value := range headers[key] {
			fmt.Fprintf(&b, "%s: %s\r\n", key, value)
		}
	}
	b.WriteString("\r\n")
	return b.Bytes()
}

// encodeResponse serializes a response. version should be the request's
// protocol ("HTTP/1.1" or "HTTP/1.0").
func encodeResponse(resp *voyhttp.Response, keepAlive, head bool, version string) []byte {
	if resp == nil {
		resp = &voyhttp.Response{StatusCode: 500, Body: []byte("internal error")}
	}
	code := resp.StatusCode
	if code == 0 {
		code = 200
	}
	bodyAllowed := !head && code != 204 && code != 304 && code >= 200
	chunked := len(resp.Trailers) > 0 && bodyAllowed

	var b bytes.Buffer
	b.Write(encodeResponseHeaders(resp, keepAlive, head, version, chunked))

	if bodyAllowed && len(resp.Body) > 0 {
		if chunked {
			fmt.Fprintf(&b, "%x\r\n", len(resp.Body))
			b.Write(resp.Body)
			b.WriteString("\r\n0\r\n")
			for key, values := range resp.Trailers {
				for _, value := range values {
					fmt.Fprintf(&b, "%s: %s\r\n", key, value)
				}
			}
			b.WriteString("\r\n")
		} else {
			b.Write(resp.Body)
		}
	}
	return b.Bytes()
}
