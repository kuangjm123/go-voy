// Package redistest provides an in-process RESP2 TCP server for unit and
// multi-replica E2E tests without requiring an external Redis daemon.
package redistest

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// Server is a lightweight in-process RESP2 server supporting AUTH, SELECT,
// PING, GET, and EVAL for the policy Lua scripts.
type Server struct {
	ln     net.Listener
	mu     sync.Mutex
	kv     map[string]string
	exp    map[string]time.Time
	hashes map[string]map[string]string
	zsets  map[string]map[string]int64
	conns  map[net.Conn]struct{}
	closed bool
	wg     sync.WaitGroup
}

// New starts an in-process RESP2 server on 127.0.0.1:0 and registers t.Cleanup.
func New(t testing.TB) *Server {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("redistest listen: %v", err)
	}
	s := &Server{
		ln:     ln,
		kv:     make(map[string]string),
		exp:    make(map[string]time.Time),
		hashes: make(map[string]map[string]string),
		zsets:  make(map[string]map[string]int64),
		conns:  make(map[net.Conn]struct{}),
	}
	s.wg.Add(1)
	go s.acceptLoop()
	t.Cleanup(s.Close)
	return s
}

// Addr returns host:port.
func (s *Server) Addr() string { return s.ln.Addr().String() }

// Get returns a counter value for test assertions.
func (s *Server) Get(key string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, _ := strconv.ParseInt(s.kv[key], 10, 64)
	return v
}

// HashField returns a hash field value for test assertions.
func (s *Server) HashField(key, field string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if h := s.hashes[key]; h != nil {
		return h[field]
	}
	return ""
}

// ZCard returns the number of entries in a zset.
func (s *Server) ZCard(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.zsets[key])
}

// Close stops the server and closes all active client connections.
func (s *Server) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	conns := make([]net.Conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	_ = s.ln.Close()
	for _, c := range conns {
		_ = c.Close()
	}
	s.wg.Wait()
}

func (s *Server) acceptLoop() {
	defer s.wg.Done()
	for {
		c, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.wg.Add(1)
		go s.serveConn(c)
	}
}

func (s *Server) serveConn(c net.Conn) {
	defer s.wg.Done()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = c.Close()
		return
	}
	s.conns[c] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
		_ = c.Close()
	}()
	r := bufio.NewReader(c)
	w := bufio.NewWriter(c)
	for {
		args, err := readArray(r)
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		cmd := strings.ToUpper(args[0])
		switch cmd {
		case "PING":
			_, _ = w.WriteString("+PONG\r\n")
		case "AUTH", "SELECT":
			_, _ = w.WriteString("+OK\r\n")
		case "SET":
			if len(args) < 3 {
				_, _ = w.WriteString("-ERR wrong number of arguments\r\n")
			} else {
				s.mu.Lock()
				s.kv[args[1]] = args[2]
				delete(s.exp, args[1])
				for i := 3; i+1 < len(args); i += 2 {
					opt := strings.ToUpper(args[i])
					n, err := strconv.ParseInt(args[i+1], 10, 64)
					if err == nil && n > 0 {
						switch opt {
						case "PX":
							s.exp[args[1]] = time.Now().Add(time.Duration(n) * time.Millisecond)
						case "EX":
							s.exp[args[1]] = time.Now().Add(time.Duration(n) * time.Second)
						}
					}
				}
				s.mu.Unlock()
				_, _ = w.WriteString("+OK\r\n")
			}
		case "PTTL":
			if len(args) < 2 {
				_, _ = w.WriteString("-ERR wrong number of arguments\r\n")
			} else {
				s.mu.Lock()
				_, exists := s.kv[args[1]]
				expAt, hasExp := s.exp[args[1]]
				if exists && hasExp && !time.Now().Before(expAt) {
					delete(s.kv, args[1])
					delete(s.exp, args[1])
					exists = false
				}
				s.mu.Unlock()
				if !exists {
					_, _ = w.WriteString(":-2\r\n")
				} else if !hasExp {
					_, _ = w.WriteString(":-1\r\n")
				} else {
					ms := time.Until(expAt).Milliseconds()
					if ms < 1 {
						ms = 1
					}
					_, _ = fmt.Fprintf(w, ":%d\r\n", ms)
				}
			}
		case "GET":
			if len(args) < 2 {
				_, _ = w.WriteString("-ERR wrong number of arguments\r\n")
			} else {
				s.mu.Lock()
				val, ok := s.kv[args[1]]
				s.mu.Unlock()
				if !ok {
					_, _ = w.WriteString("$-1\r\n")
				} else {
					_, _ = fmt.Fprintf(w, "$%d\r\n%s\r\n", len(val), val)
				}
			}
		case "EVAL":
			reply := s.handleEval(args[1:])
			_, _ = w.WriteString(reply)
		default:
			_, _ = fmt.Fprintf(w, "-ERR unknown command %s\r\n", cmd)
		}
		if err := w.Flush(); err != nil {
			return
		}
	}
}

func (s *Server) handleEval(args []string) string {
	if len(args) < 2 {
		return "-ERR wrong number of arguments for EVAL\r\n"
	}
	script := args[0]
	numKeys, err := strconv.Atoi(args[1])
	if err != nil || len(args) < 2+numKeys {
		return "-ERR invalid numkeys\r\n"
	}
	keys := args[2 : 2+numKeys]
	argv := args[2+numKeys:]

	s.mu.Lock()
	defer s.mu.Unlock()

	switch {
	case strings.Contains(script, "INCR") && strings.Contains(script, "cur + 1 > limit"):
		limit, _ := strconv.ParseInt(argv[0], 10, 64)
		cur, _ := strconv.ParseInt(s.kv[keys[0]], 10, 64)
		if cur+1 > limit {
			return ":0\r\n"
		}
		s.kv[keys[0]] = strconv.FormatInt(cur+1, 10)
		return ":1\r\n"

	case strings.Contains(script, "ZREMRANGEBYSCORE"):
		nowMs, _ := strconv.ParseInt(argv[0], 10, 64)
		expMs, _ := strconv.ParseInt(argv[1], 10, 64)
		limit, _ := strconv.ParseInt(argv[2], 10, 64)
		token := argv[3]
		zs := s.zsets[keys[0]]
		if zs == nil {
			zs = make(map[string]int64)
			s.zsets[keys[0]] = zs
		}
		for m, score := range zs {
			if score <= nowMs {
				delete(zs, m)
			}
		}
		if int64(len(zs)) >= limit {
			return ":0\r\n"
		}
		zs[token] = expMs
		return ":1\r\n"

	case strings.Contains(script, "ZREM"):
		zs := s.zsets[keys[0]]
		if zs == nil {
			return ":0\r\n"
		}
		if _, ok := zs[argv[0]]; ok {
			delete(zs, argv[0])
			return ":1\r\n"
		}
		return ":0\r\n"

	case strings.Contains(script, "local est = tonumber(ARGV[2])") && strings.Contains(script, "cur + est > limit"):
		h := s.hashes[keys[1]]
		if h != nil && h["state"] != "" {
			return ":1\r\n"
		}
		limit, _ := strconv.ParseInt(argv[0], 10, 64)
		est, _ := strconv.ParseInt(argv[1], 10, 64)
		cur, _ := strconv.ParseInt(s.kv[keys[0]], 10, 64)
		if cur+est > limit {
			return ":0\r\n"
		}
		s.kv[keys[0]] = strconv.FormatInt(cur+est, 10)
		s.hashes[keys[1]] = map[string]string{
			"state":     "RESERVED",
			"estimated": strconv.FormatInt(est, 10),
		}
		return ":1\r\n"

	case strings.Contains(script, "maxRes") && strings.Contains(script, "cur + est > hard"):
		hard, _ := strconv.ParseInt(argv[0], 10, 64)
		soft, _ := strconv.ParseInt(argv[1], 10, 64)
		maxRes, _ := strconv.ParseInt(argv[2], 10, 64)
		est, _ := strconv.ParseInt(argv[3], 10, 64)
		h := s.hashes[keys[1]]
		if h != nil && h["state"] != "" {
			cur, _ := strconv.ParseInt(s.kv[keys[0]], 10, 64)
			sb := int64(0)
			if soft > 0 && cur >= soft {
				sb = 1
			}
			return fmt.Sprintf("*2\r\n:1\r\n:%d\r\n", sb)
		}
		if est > maxRes {
			return "*2\r\n:0\r\n:0\r\n"
		}
		cur, _ := strconv.ParseInt(s.kv[keys[0]], 10, 64)
		if cur+est > hard {
			return "*2\r\n:0\r\n:0\r\n"
		}
		next := cur + est
		s.kv[keys[0]] = strconv.FormatInt(next, 10)
		s.hashes[keys[1]] = map[string]string{
			"state":     "RESERVED",
			"estimated": strconv.FormatInt(est, 10),
		}
		sb := int64(0)
		if soft > 0 && next >= soft {
			sb = 1
		}
		return fmt.Sprintf("*2\r\n:1\r\n:%d\r\n", sb)

	case strings.Contains(script, "'SETTLED'"):
		h := s.hashes[keys[1]]
		if h == nil || h["state"] != "RESERVED" {
			return ":0\r\n"
		}
		est, _ := strconv.ParseInt(h["estimated"], 10, 64)
		actual, _ := strconv.ParseInt(argv[0], 10, 64)
		cur, _ := strconv.ParseInt(s.kv[keys[0]], 10, 64)
		next := cur + (actual - est)
		if next < 0 {
			next = 0
		}
		s.kv[keys[0]] = strconv.FormatInt(next, 10)
		h["state"] = "SETTLED"
		h["actual"] = strconv.FormatInt(actual, 10)
		return ":1\r\n"

	case strings.Contains(script, "'RELEASED'"):
		h := s.hashes[keys[1]]
		if h == nil || h["state"] != "RESERVED" {
			return ":0\r\n"
		}
		est, _ := strconv.ParseInt(h["estimated"], 10, 64)
		cur, _ := strconv.ParseInt(s.kv[keys[0]], 10, 64)
		next := cur - est
		if next < 0 {
			next = 0
		}
		s.kv[keys[0]] = strconv.FormatInt(next, 10)
		h["state"] = "RELEASED"
		return ":1\r\n"

	case strings.Contains(script, "'UNKNOWN'"):
		h := s.hashes[keys[1]]
		if h == nil || h["state"] != "RESERVED" {
			return ":0\r\n"
		}
		h["state"] = "UNKNOWN"
		return ":1\r\n"

	default:
		_ = time.Now()
		return "-ERR unsupported script\r\n"
	}
}

func readArray(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimSuffix(line, "\r\n")
	if !strings.HasPrefix(line, "*") {
		return nil, fmt.Errorf("expected array, got %q", line)
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}
	out := make([]string, n)
	for i := 0; i < n; i++ {
		hdr, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		hdr = strings.TrimSuffix(hdr, "\r\n")
		if !strings.HasPrefix(hdr, "$") {
			return nil, fmt.Errorf("expected bulk, got %q", hdr)
		}
		sz, err := strconv.Atoi(hdr[1:])
		if err != nil {
			return nil, err
		}
		buf := make([]byte, sz+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		out[i] = string(buf[:sz])
	}
	return out, nil
}
