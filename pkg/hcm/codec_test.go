package hcm

import (
	"strings"
	"testing"

	voyhttp "go-voy/pkg/http"
)

func testResponse() voyhttp.Response {
	return voyhttp.Response{
		StatusCode: 200,
		Headers:    voyhttp.HeaderMap{"Content-Type": []string{"text/plain"}},
		Body:       []byte("ok"),
	}
}

func TestParseRequestHeadersOnly(t *testing.T) {
	raw := "GET /hello?x=1 HTTP/1.1\r\nHost: example.com\r\nX-Test: yes\r\n\r\n"
	req, consumed, needMore, err := parseRequest([]byte(raw), 1024)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if needMore {
		t.Fatal("unexpected needMore")
	}
	if consumed != len(raw) {
		t.Fatalf("consumed = %d, want %d", consumed, len(raw))
	}
	if req.Method != "GET" || req.Path != "/hello?x=1" || req.Host != "example.com" {
		t.Fatalf("unexpected request: %+v", req)
	}
	if req.Headers.Get("X-Test") != "yes" {
		t.Fatalf("header not parsed: %v", req.Headers)
	}
}

func TestParseRequestContentLength(t *testing.T) {
	body := "hello"
	raw := "POST /submit HTTP/1.1\r\nHost: example.com\r\nContent-Length: 5\r\n\r\n" + body
	req, consumed, needMore, err := parseRequest([]byte(raw), 1024)
	if err != nil || needMore {
		t.Fatalf("parse: err=%v needMore=%v", err, needMore)
	}
	if consumed != len(raw) {
		t.Fatalf("consumed = %d, want %d", consumed, len(raw))
	}
	if string(req.Body) != body {
		t.Fatalf("body = %q", req.Body)
	}
}

func TestParseRequestChunked(t *testing.T) {
	raw := strings.Join([]string{
		"POST /submit HTTP/1.1",
		"Host: example.com",
		"Transfer-Encoding: chunked",
		"",
		"5", "hello", "0", "X-Trailer: done", "", "",
	}, "\r\n")
	req, consumed, needMore, err := parseRequest([]byte(raw), 1024)
	if err != nil || needMore {
		t.Fatalf("parse: err=%v needMore=%v", err, needMore)
	}
	if consumed != len(raw) {
		t.Fatalf("consumed = %d, want %d", consumed, len(raw))
	}
	if string(req.Body) != "hello" {
		t.Fatalf("body = %q", req.Body)
	}
	if req.Trailers.Get("X-Trailer") != "done" {
		t.Fatalf("trailers = %v", req.Trailers)
	}
}

func TestParseRequestIncomplete(t *testing.T) {
	_, _, needMore, err := parseRequest([]byte("GET / HTTP/1.1\r\nHost: example.com\r\n"), 1024)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if !needMore {
		t.Fatal("expected needMore")
	}
}

func TestEncodeResponse(t *testing.T) {
	resp := testResponse()
	raw := string(encodeResponse(&resp, true, false, "HTTP/1.1"))
	if !strings.Contains(raw, "HTTP/1.1 200 OK\r\n") {
		t.Fatalf("missing status line: %q", raw)
	}
	if !strings.Contains(raw, "Content-Length: 2\r\n") {
		t.Fatalf("missing content length: %q", raw)
	}
	if !strings.HasSuffix(raw, "\r\n\r\nok") {
		t.Fatalf("unexpected body: %q", raw)
	}
}

func TestParseRequestHeaderAndBodyLimits(t *testing.T) {
	req431 := "GET / HTTP/1.1\r\nHost: example.com\r\nX-Big: " + strings.Repeat("a", 128) + "\r\n\r\n"
	_, _, _, err := parseRequestWithLimits([]byte(req431), 64, 1024)
	pe, ok := err.(*parseError)
	if !ok || pe.status != 431 {
		t.Fatalf("expected 431 parseError for oversized headers, got %v", err)
	}

	req413 := "POST / HTTP/1.1\r\nHost: example.com\r\nContent-Length: 200\r\n\r\n" + strings.Repeat("x", 200)
	_, _, _, err = parseRequestWithLimits([]byte(req413), 1024, 100)
	pe, ok = err.(*parseError)
	if !ok || pe.status != 413 {
		t.Fatalf("expected 413 parseError for oversized body, got %v", err)
	}
}
