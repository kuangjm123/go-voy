// Package redistest provides an in-process RESP2 TCP server for unit and
// multi-replica E2E tests without requiring an external Redis daemon.
package redistest

import (
	"bufio"
	"fmt"
	"io"
	"math"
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

// Set sets a raw key value for test setup (e.g. legacy quota key seeding).
func (s *Server) Set(key, val string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.kv[key] = val
}

// GetString returns a raw string value for test assertions.
func (s *Server) GetString(key string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.kv[key]
}

// ZScore returns the score of a member in a zset.
func (s *Server) ZScore(key, member string) (int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if zs := s.zsets[key]; zs != nil {
		v, ok := zs[member]
		return v, ok
	}
	return 0, false
}

// Exists reports whether key currently exists in kv, hashes, or zsets (and is not expired).
func (s *Server) Exists(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.existsLocked(key)
}

// TTL returns the remaining TTL for key, or -2*time.Second if absent, or -1*time.Second if persistent.
func (s *Server) TTL(key string) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.existsLocked(key) {
		return -2 * time.Second
	}
	expAt, ok := s.exp[key]
	if !ok {
		return -1 * time.Second
	}
	rem := time.Until(expAt)
	if rem < 0 {
		return 0
	}
	return rem
}

// DeleteKey removes key from kv, hashes, zsets, and expiration tracking (simulating key expiration).
func (s *Server) DeleteKey(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.kv, key)
	delete(s.hashes, key)
	delete(s.zsets, key)
	delete(s.exp, key)
}

func (s *Server) existsLocked(key string) bool {
	if expAt, ok := s.exp[key]; ok && !time.Now().Before(expAt) {
		delete(s.kv, key)
		delete(s.hashes, key)
		delete(s.zsets, key)
		delete(s.exp, key)
		return false
	}
	if _, ok := s.kv[key]; ok {
		return true
	}
	if _, ok := s.hashes[key]; ok {
		return true
	}
	if _, ok := s.zsets[key]; ok {
		return true
	}
	return false
}

func (s *Server) kvExistsLocked(key string) bool {
	if expAt, ok := s.exp[key]; ok && !time.Now().Before(expAt) {
		delete(s.kv, key)
		delete(s.exp, key)
		return false
	}
	_, ok := s.kv[key]
	return ok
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
		case "DEL":
			if len(args) < 2 {
				_, _ = w.WriteString("-ERR wrong number of arguments\r\n")
			} else {
				s.mu.Lock()
				var deleted int
				for _, k := range args[1:] {
					if _, ok := s.kv[k]; ok {
						delete(s.kv, k)
						delete(s.exp, k)
						deleted++
					}
					if _, ok := s.hashes[k]; ok {
						delete(s.hashes, k)
						deleted++
					}
					if _, ok := s.zsets[k]; ok {
						delete(s.zsets, k)
						deleted++
					}
				}
				s.mu.Unlock()
				_, _ = fmt.Fprintf(w, ":%d\r\n", deleted)
			}
		case "ZCARD":
			if len(args) < 2 {
				_, _ = w.WriteString("-ERR wrong number of arguments\r\n")
			} else {
				s.mu.Lock()
				n := len(s.zsets[args[1]])
				s.mu.Unlock()
				_, _ = fmt.Fprintf(w, ":%d\r\n", n)
			}
		case "ZREMRANGEBYSCORE":
			if len(args) < 4 {
				_, _ = w.WriteString("-ERR wrong number of arguments\r\n")
			} else {
				maxScore, _ := strconv.ParseInt(args[3], 10, 64)
				s.mu.Lock()
				var removed int
				if zs := s.zsets[args[1]]; zs != nil {
					for m, sc := range zs {
						if sc <= maxScore {
							delete(zs, m)
							removed++
						}
					}
				}
				s.mu.Unlock()
				_, _ = fmt.Fprintf(w, ":%d\r\n", removed)
			}
		case "MGET":
			if len(args) < 2 {
				_, _ = w.WriteString("-ERR wrong number of arguments\r\n")
			} else {
				s.mu.Lock()
				_, _ = fmt.Fprintf(w, "*%d\r\n", len(args)-1)
				for _, k := range args[1:] {
					val, ok := s.kv[k]
					if !ok {
						_, _ = w.WriteString("$-1\r\n")
					} else {
						_, _ = fmt.Fprintf(w, "$%d\r\n%s\r\n", len(val), val)
					}
				}
				s.mu.Unlock()
			}
		case "EVALSHA":
			_, _ = w.WriteString("-NOSCRIPT No matching script\r\n")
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
	case strings.Contains(script, "AIGW_QUOTA_BACKFILL"):
		amt, _ := strconv.ParseInt(argv[0], 10, 64)
		if amt <= 0 {
			return ":0\r\n"
		}
		cur, _ := strconv.ParseInt(s.kv[keys[0]], 10, 64)
		s.kv[keys[0]] = strconv.FormatInt(cur+amt, 10)
		return ":1\r\n"

	case strings.Contains(script, "AIGW_GCRA_CHECK"):
		now, _ := strconv.ParseFloat(argv[0], 64)
		qpm, _ := strconv.ParseFloat(argv[1], 64)
		burst, _ := strconv.ParseFloat(argv[2], 64)
		isShadow, _ := strconv.Atoi(argv[3])
		if qpm <= 0 || burst <= 0 {
			return "*5\r\n:0\r\n:0\r\n:0\r\n:0\r\n:1000\r\n"
		}
		emission := 60000.0 / qpm
		limitSpan := burst * emission
		curTat, _ := strconv.ParseFloat(s.kv[keys[0]], 64)
		baseTat := curTat
		if baseTat < now {
			baseTat = now
		}
		newTat := baseTat + emission
		limitAt := now + limitSpan
		if newTat > limitAt {
			retryAfter := int64(math.Ceil(newTat - limitAt))
			if retryAfter < 1 {
				retryAfter = 1
			}
			resetAfter := int64(math.Ceil(curTat - now))
			if resetAfter < 0 {
				resetAfter = 0
			}
			if isShadow == 1 {
				return fmt.Sprintf("*5\r\n:1\r\n:1\r\n:0\r\n:%d\r\n:%d\r\n", resetAfter, retryAfter)
			}
			return fmt.Sprintf("*5\r\n:0\r\n:0\r\n:0\r\n:%d\r\n:%d\r\n", resetAfter, retryAfter)
		}
		s.kv[keys[0]] = strconv.FormatInt(int64(math.Ceil(newTat)), 10)
		rem := int64(math.Floor((limitAt - newTat) / emission))
		if rem < 0 {
			rem = 0
		}
		resetAfter := int64(math.Ceil(newTat - now))
		if resetAfter < 0 {
			resetAfter = 0
		}
		return fmt.Sprintf("*5\r\n:1\r\n:0\r\n:%d\r\n:%d\r\n:0\r\n", rem, resetAfter)

	case strings.Contains(script, "AIGW_GCRA_ROLLBACK"):
		now, _ := strconv.ParseFloat(argv[0], 64)
		qpm, _ := strconv.ParseFloat(argv[1], 64)
		if qpm <= 0 {
			return ":0\r\n"
		}
		curTat, _ := strconv.ParseFloat(s.kv[keys[0]], 64)
		if curTat <= now {
			return ":0\r\n"
		}
		emission := 60000.0 / qpm
		newTat := curTat - emission
		if newTat < now {
			newTat = now
		}
		s.kv[keys[0]] = strconv.FormatInt(int64(math.Ceil(newTat)), 10)
		return ":1\r\n"

	case strings.Contains(script, "AIGW_CONC_MULTI"):
		nowMs, _ := strconv.ParseInt(argv[0], 10, 64)
		expMs, _ := strconv.ParseInt(argv[1], 10, 64)
		token := argv[2]
		n, _ := strconv.Atoi(argv[4])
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
		cur := int64(len(zs))
		var breachedIdx int64
		var shadowMask int64
		for i := 0; i < n; i++ {
			lim, _ := strconv.ParseInt(argv[5+i*2], 10, 64)
			isSh, _ := strconv.Atoi(argv[6+i*2])
			if cur >= lim {
				if isSh == 1 {
					shadowMask += 1 << uint(i)
				} else if breachedIdx == 0 {
					breachedIdx = int64(i + 1)
				}
			}
		}
		if breachedIdx > 0 {
			return fmt.Sprintf("*4\r\n:0\r\n:%d\r\n:%d\r\n:%d\r\n", cur, breachedIdx, shadowMask)
		}
		zs[token] = expMs
		return fmt.Sprintf("*4\r\n:1\r\n:%d\r\n:0\r\n:%d\r\n", cur+1, shadowMask)

	case strings.Contains(script, "AIGW_CONC_RENEW"):
		token := argv[0]
		newExpMs, _ := strconv.ParseInt(argv[1], 10, 64)
		zs := s.zsets[keys[0]]
		if zs == nil {
			return ":0\r\n"
		}
		if _, ok := zs[token]; !ok {
			return ":0\r\n"
		}
		zs[token] = newExpMs
		return ":1\r\n"

	case strings.Contains(script, "AIGW_TPM_MULTI"):
		h := s.hashes[keys[1]]
		if h != nil && h["state"] != "" {
			cur, _ := strconv.ParseInt(s.kv[keys[0]], 10, 64)
			return fmt.Sprintf("*4\r\n:1\r\n:%d\r\n:0\r\n:0\r\n", cur)
		}
		est, _ := strconv.ParseInt(argv[0], 10, 64)
		if est < 0 {
			return "*4\r\n:0\r\n:0\r\n:1\r\n:0\r\n"
		}
		cur, _ := strconv.ParseInt(s.kv[keys[0]], 10, 64)
		n, _ := strconv.Atoi(argv[3])
		var breachedIdx int64
		var shadowMask int64
		for i := 0; i < n; i++ {
			lim, _ := strconv.ParseInt(argv[4+i*2], 10, 64)
			isSh, _ := strconv.Atoi(argv[5+i*2])
			if cur+est > lim {
				if isSh == 1 {
					shadowMask += 1 << uint(i)
				} else if breachedIdx == 0 {
					breachedIdx = int64(i + 1)
				}
			}
		}
		if breachedIdx > 0 {
			return fmt.Sprintf("*4\r\n:0\r\n:%d\r\n:%d\r\n:%d\r\n", cur, breachedIdx, shadowMask)
		}
		next := cur + est
		s.kv[keys[0]] = strconv.FormatInt(next, 10)
		if _, hasExp := s.exp[keys[0]]; !hasExp {
			if cTTL, _ := strconv.ParseInt(argv[1], 10, 64); cTTL > 0 {
				s.exp[keys[0]] = time.Now().Add(time.Duration(cTTL) * time.Second)
			}
		}
		s.hashes[keys[1]] = map[string]string{
			"state":     "RESERVED",
			"estimated": strconv.FormatInt(est, 10),
		}
		if rTTL, _ := strconv.ParseInt(argv[2], 10, 64); rTTL > 0 {
			s.exp[keys[1]] = time.Now().Add(time.Duration(rTTL) * time.Second)
		}
		return fmt.Sprintf("*4\r\n:1\r\n:%d\r\n:0\r\n:%d\r\n", next, shadowMask)

	case strings.Contains(script, "AIGW_QUOTA_MULTI"):
		cur, _ := strconv.ParseInt(s.kv[keys[0]], 10, 64)
		n, _ := strconv.Atoi(argv[3])
		h := s.hashes[keys[1]]
		if h != nil && h["state"] != "" {
			prevEst, _ := strconv.ParseInt(h["estimated"], 10, 64)
			sb := int64(0)
			for i := 0; i < n; i++ {
				soft, _ := strconv.ParseInt(argv[5+i*4], 10, 64)
				if soft > 0 && cur >= soft {
					sb = 1
				}
			}
			return fmt.Sprintf("*6\r\n:1\r\n:%d\r\n:%d\r\n:0\r\n:0\r\n:%d\r\n", prevEst, sb, cur)
		}
		est, _ := strconv.ParseInt(argv[0], 10, 64)
		if est < 0 {
			return fmt.Sprintf("*6\r\n:0\r\n:0\r\n:0\r\n:1\r\n:0\r\n:%d\r\n", cur)
		}
		minEnforceHard := int64(-1)
		minEnforceHardIdx := int64(0)
		maxResBreachIdx := int64(0)
		for i := 0; i < n; i++ {
			hard, _ := strconv.ParseInt(argv[4+i*4], 10, 64)
			maxRes, _ := strconv.ParseInt(argv[6+i*4], 10, 64)
			isSh, _ := strconv.Atoi(argv[7+i*4])
			if isSh == 0 {
				if maxRes > 0 && est > maxRes && maxResBreachIdx == 0 {
					maxResBreachIdx = int64(i + 1)
				}
				if minEnforceHard < 0 || hard < minEnforceHard {
					minEnforceHard = hard
					minEnforceHardIdx = int64(i + 1)
				}
			}
		}
		if maxResBreachIdx > 0 {
			return fmt.Sprintf("*6\r\n:0\r\n:0\r\n:0\r\n:%d\r\n:0\r\n:%d\r\n", maxResBreachIdx, cur)
		}
		reserveAmt := est
		if minEnforceHard >= 0 {
			if cur >= minEnforceHard {
				return fmt.Sprintf("*6\r\n:0\r\n:0\r\n:0\r\n:%d\r\n:0\r\n:%d\r\n", minEnforceHardIdx, cur)
			}
			remaining := minEnforceHard - cur
			if remaining < reserveAmt {
				reserveAmt = remaining
			}
		}
		var shadowMask int64
		var softBreached int64
		nextTotal := cur + reserveAmt
		for i := 0; i < n; i++ {
			hard, _ := strconv.ParseInt(argv[4+i*4], 10, 64)
			soft, _ := strconv.ParseInt(argv[5+i*4], 10, 64)
			isSh, _ := strconv.Atoi(argv[7+i*4])
			if soft > 0 && nextTotal >= soft {
				softBreached = 1
			}
			if isSh == 1 && nextTotal > hard {
				shadowMask += 1 << uint(i)
			}
		}
		mainCur, _ := strconv.ParseInt(s.kv[keys[0]], 10, 64)
		s.kv[keys[0]] = strconv.FormatInt(mainCur+reserveAmt, 10)
		if pTTL, _ := strconv.ParseInt(argv[1], 10, 64); pTTL > 0 {
			if _, hasExp := s.exp[keys[0]]; !hasExp {
				s.exp[keys[0]] = time.Now().Add(time.Duration(pTTL) * time.Second)
			}
		}
		s.hashes[keys[1]] = map[string]string{
			"state":     "RESERVED",
			"estimated": strconv.FormatInt(reserveAmt, 10),
		}
		if rTTL, _ := strconv.ParseInt(argv[2], 10, 64); rTTL > 0 {
			s.exp[keys[1]] = time.Now().Add(time.Duration(rTTL) * time.Second)
		}
		return fmt.Sprintf("*6\r\n:1\r\n:%d\r\n:%d\r\n:0\r\n:%d\r\n:%d\r\n", reserveAmt, softBreached, shadowMask, nextTotal)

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

	case strings.Contains(script, "'SETTLED'"):
		if !s.existsLocked(keys[1]) {
			return ":-1\r\n"
		}
		h := s.hashes[keys[1]]
		if h == nil || h["state"] == "" {
			return ":-1\r\n"
		}
		if h["state"] != "RESERVED" {
			return ":0\r\n"
		}
		est, _ := strconv.ParseInt(h["estimated"], 10, 64)
		actual, _ := strconv.ParseInt(argv[0], 10, 64)
		delta := actual - est
		if delta != 0 && s.kvExistsLocked(keys[0]) {
			cur, _ := strconv.ParseInt(s.kv[keys[0]], 10, 64)
			next := cur + delta
			if next < 0 {
				next = 0
			}
			s.kv[keys[0]] = strconv.FormatInt(next, 10)
		}
		h["state"] = "SETTLED"
		h["actual"] = strconv.FormatInt(actual, 10)
		if len(argv) >= 2 {
			if termTTL, _ := strconv.ParseInt(argv[1], 10, 64); termTTL > 0 {
				s.exp[keys[1]] = time.Now().Add(time.Duration(termTTL) * time.Second)
			}
		}
		return ":1\r\n"

	case strings.Contains(script, "'RELEASED'"):
		if !s.existsLocked(keys[1]) {
			return ":-1\r\n"
		}
		h := s.hashes[keys[1]]
		if h == nil || h["state"] == "" {
			return ":-1\r\n"
		}
		if h["state"] != "RESERVED" {
			return ":0\r\n"
		}
		est, _ := strconv.ParseInt(h["estimated"], 10, 64)
		if est > 0 && s.kvExistsLocked(keys[0]) {
			cur, _ := strconv.ParseInt(s.kv[keys[0]], 10, 64)
			next := cur - est
			if next < 0 {
				next = 0
			}
			s.kv[keys[0]] = strconv.FormatInt(next, 10)
		}
		h["state"] = "RELEASED"
		if len(argv) >= 1 {
			if termTTL, _ := strconv.ParseInt(argv[0], 10, 64); termTTL > 0 {
				s.exp[keys[1]] = time.Now().Add(time.Duration(termTTL) * time.Second)
			}
		}
		return ":1\r\n"

	case strings.Contains(script, "'UNKNOWN'"):
		if !s.existsLocked(keys[1]) {
			return ":-1\r\n"
		}
		h := s.hashes[keys[1]]
		if h == nil || h["state"] == "" {
			return ":-1\r\n"
		}
		if h["state"] != "RESERVED" {
			return ":0\r\n"
		}
		h["state"] = "UNKNOWN"
		if len(argv) >= 1 {
			if termTTL, _ := strconv.ParseInt(argv[0], 10, 64); termTTL > 0 {
				s.exp[keys[1]] = time.Now().Add(time.Duration(termTTL) * time.Second)
			}
		}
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
