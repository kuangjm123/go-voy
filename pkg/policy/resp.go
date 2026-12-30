package policy

import (
	"bufio"
	"context"
	"crypto/sha1"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// respClient is a lightweight, zero-dependency RESP2 Redis client with bounded
// connection pooling, TLS, AUTH, SELECT, and context-bounded Eval.
type respClient struct {
	addr     string
	db       int
	username string
	password string
	tlsCfg   *tls.Config

	mu     sync.Mutex
	idle   []*respConn
	closed bool
}

type respConn struct {
	conn net.Conn
	r    *bufio.Reader
	w    *bufio.Writer
}

type respConfig struct {
	Address   string
	DB        int
	Username  string
	Password  string
	TLSCAFile string
}

func newRESPClient(cfg respConfig) (*respClient, error) {
	var tlsCfg *tls.Config
	if cfg.TLSCAFile != "" {
		caBytes, err := os.ReadFile(cfg.TLSCAFile)
		if err != nil {
			return nil, fmt.Errorf("redis tls ca_file %q: %w", cfg.TLSCAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caBytes) {
			return nil, fmt.Errorf("redis tls ca_file %q: invalid PEM", cfg.TLSCAFile)
		}
		serverName := cfg.Address
		if host, _, splitErr := net.SplitHostPort(cfg.Address); splitErr == nil && host != "" {
			serverName = host
		}
		tlsCfg = &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    pool,
			ServerName: serverName,
		}
	}
	return &respClient{
		addr:     cfg.Address,
		db:       cfg.DB,
		username: cfg.Username,
		password: cfg.Password,
		tlsCfg:   tlsCfg,
	}, nil
}

func (c *respClient) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	idle := c.idle
	c.idle = nil
	c.mu.Unlock()
	for _, rc := range idle {
		_ = rc.conn.Close()
	}
	return nil
}

func (c *respClient) Eval(ctx context.Context, script string, keys []string, args ...string) (any, error) {
	sum := sha1.Sum([]byte(script))
	sha := hex.EncodeToString(sum[:])

	cmd := make([]string, 0, 3+len(keys)+len(args))
	cmd = append(cmd, "EVALSHA", sha, strconv.Itoa(len(keys)))
	cmd = append(cmd, keys...)
	cmd = append(cmd, args...)
	val, err := c.do(ctx, cmd...)
	if err != nil && (strings.Contains(err.Error(), "NOSCRIPT") || strings.Contains(err.Error(), "unknown command")) {
		cmd[0] = "EVAL"
		cmd[1] = script
		return c.do(ctx, cmd...)
	}
	return val, err
}

// evalCmd describes one Lua script invocation inside a pipelined batch.
type evalCmd struct {
	script string
	keys   []string
	args   []string
}

// evalReply holds the value or error for one command in EvalPipeline.
type evalReply struct {
	val any
	err error
}

// EvalPipeline executes multiple Lua scripts in a single Redis round-trip via
// pipelining, automatically retrying any NOSCRIPT replies with full EVAL.
func (c *respClient) EvalPipeline(ctx context.Context, cmds []evalCmd) ([]evalReply, error) {
	if len(cmds) == 0 {
		return nil, nil
	}
	rawCmds := make([][]string, len(cmds))
	for i, ec := range cmds {
		sum := sha1.Sum([]byte(ec.script))
		sha := hex.EncodeToString(sum[:])
		cmd := make([]string, 0, 3+len(ec.keys)+len(ec.args))
		cmd = append(cmd, "EVALSHA", sha, strconv.Itoa(len(ec.keys)))
		cmd = append(cmd, ec.keys...)
		cmd = append(cmd, ec.args...)
		rawCmds[i] = cmd
	}

	replies, err := c.doPipeline(ctx, rawCmds)
	if err != nil {
		return nil, err
	}

	// Retry any NOSCRIPT / unknown command EVALSHA items in a single fallback pipeline.
	var retryIdx []int
	var retryCmds [][]string
	for i, rep := range replies {
		if rep.err != nil && (strings.Contains(rep.err.Error(), "NOSCRIPT") || strings.Contains(rep.err.Error(), "unknown command")) {
			ec := cmds[i]
			cmd := make([]string, 0, 3+len(ec.keys)+len(ec.args))
			cmd = append(cmd, "EVAL", ec.script, strconv.Itoa(len(ec.keys)))
			cmd = append(cmd, ec.keys...)
			cmd = append(cmd, ec.args...)
			retryIdx = append(retryIdx, i)
			retryCmds = append(retryCmds, cmd)
		}
	}
	if len(retryCmds) > 0 {
		retryReplies, err := c.doPipeline(ctx, retryCmds)
		if err != nil {
			return nil, err
		}
		for j, idx := range retryIdx {
			replies[idx] = retryReplies[j]
		}
	}
	return replies, nil
}

func (c *respClient) doPipeline(ctx context.Context, cmds [][]string) ([]evalReply, error) {
	rc, err := c.acquire(ctx)
	if err != nil {
		return nil, err
	}
	reusable := false
	done := make(chan struct{})
	watcherDone := make(chan struct{})
	defer func() {
		close(done)
		<-watcherDone
		if !reusable {
			_ = rc.conn.Close()
			return
		}
		_ = rc.conn.SetDeadline(time.Time{})
		c.release(rc)
	}()

	if deadline, ok := ctx.Deadline(); ok {
		_ = rc.conn.SetDeadline(deadline)
	}
	go func() {
		defer close(watcherDone)
		select {
		case <-ctx.Done():
			_ = rc.conn.SetDeadline(time.Now())
		case <-done:
		}
	}()

	for _, args := range cmds {
		if err := writeRESPCommandNoFlush(rc.w, args...); err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, err
		}
	}
	if err := rc.w.Flush(); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}

	out := make([]evalReply, len(cmds))
	for i := range cmds {
		val, err := readRESPValue(rc.r)
		if err != nil {
			if strings.HasPrefix(err.Error(), "redis: ") {
				// Redis protocol-level error (e.g. NOSCRIPT); stream stays aligned.
				out[i] = evalReply{err: err}
				continue
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, err
		}
		out[i] = evalReply{val: val}
	}
	reusable = true
	return out, nil
}

func writeRESPCommandNoFlush(w *bufio.Writer, args ...string) error {
	if _, err := fmt.Fprintf(w, "*%d\r\n", len(args)); err != nil {
		return err
	}
	for _, a := range args {
		if _, err := fmt.Fprintf(w, "$%d\r\n%s\r\n", len(a), a); err != nil {
			return err
		}
	}
	return nil
}

func (c *respClient) do(ctx context.Context, args ...string) (any, error) {
	rc, err := c.acquire(ctx)
	if err != nil {
		return nil, err
	}
	reusable := false
	done := make(chan struct{})
	watcherDone := make(chan struct{})
	defer func() {
		close(done)
		<-watcherDone
		if !reusable {
			_ = rc.conn.Close()
			return
		}
		_ = rc.conn.SetDeadline(time.Time{})
		c.release(rc)
	}()

	if deadline, ok := ctx.Deadline(); ok {
		_ = rc.conn.SetDeadline(deadline)
	}
	go func() {
		defer close(watcherDone)
		select {
		case <-ctx.Done():
			_ = rc.conn.SetDeadline(time.Now())
		case <-done:
		}
	}()

	if err := writeRESPCommand(rc.w, args...); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	val, err := readRESPValue(rc.r)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	reusable = true
	return val, nil
}

func (c *respClient) acquire(ctx context.Context) (*respConn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, errors.New("redis client closed")
	}
	if n := len(c.idle); n > 0 {
		rc := c.idle[n-1]
		c.idle = c.idle[:n-1]
		c.mu.Unlock()
		return rc, nil
	}
	c.mu.Unlock()

	dialer := net.Dialer{}
	conn, err := dialer.DialContext(ctx, "tcp", c.addr)
	if err != nil {
		return nil, err
	}
	if c.tlsCfg != nil {
		tlsConn := tls.Client(conn, c.tlsCfg.Clone())
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			_ = conn.Close()
			return nil, err
		}
		conn = tlsConn
	}
	rc := &respConn{
		conn: conn,
		r:    bufio.NewReader(conn),
		w:    bufio.NewWriter(conn),
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	if c.password != "" {
		var authArgs []string
		if c.username != "" {
			authArgs = []string{"AUTH", c.username, c.password}
		} else {
			authArgs = []string{"AUTH", c.password}
		}
		if err := writeRESPCommand(rc.w, authArgs...); err != nil {
			_ = conn.Close()
			return nil, err
		}
		if _, err := readRESPValue(rc.r); err != nil {
			_ = conn.Close()
			return nil, err
		}
	}
	if c.db > 0 {
		if err := writeRESPCommand(rc.w, "SELECT", strconv.Itoa(c.db)); err != nil {
			_ = conn.Close()
			return nil, err
		}
		if _, err := readRESPValue(rc.r); err != nil {
			_ = conn.Close()
			return nil, err
		}
	}
	_ = conn.SetDeadline(time.Time{})
	return rc, nil
}

func (c *respClient) release(rc *respConn) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || len(c.idle) >= 64 {
		_ = rc.conn.Close()
		return
	}
	c.idle = append(c.idle, rc)
}

func writeRESPCommand(w *bufio.Writer, args ...string) error {
	if _, err := fmt.Fprintf(w, "*%d\r\n", len(args)); err != nil {
		return err
	}
	for _, a := range args {
		if _, err := fmt.Fprintf(w, "$%d\r\n%s\r\n", len(a), a); err != nil {
			return err
		}
	}
	return w.Flush()
}

func readRESPValue(r *bufio.Reader) (any, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimSuffix(line, "\r\n")
	if len(line) == 0 {
		return nil, errors.New("empty resp line")
	}
	switch line[0] {
	case '+':
		return line[1:], nil
	case '-':
		return nil, errors.New("redis: " + line[1:])
	case ':':
		return strconv.ParseInt(line[1:], 10, 64)
	case '$':
		n, err := strconv.Atoi(line[1:])
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		return string(buf[:n]), nil
	case '*':
		n, err := strconv.Atoi(line[1:])
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, nil
		}
		arr := make([]any, n)
		for i := 0; i < n; i++ {
			v, err := readRESPValue(r)
			if err != nil {
				return nil, err
			}
			arr[i] = v
		}
		return arr, nil
	default:
		return nil, fmt.Errorf("unexpected resp prefix %q", line[0])
	}
}
