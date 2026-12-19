// Package admin implements the local administration HTTP server. It maps to
// source/server/admin and exposes a small subset of Envoy's admin endpoints.
package admin

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	nethttp "net/http"
	"time"
)

// Dependencies are callbacks that pull live state from the server. Using
// callbacks keeps the admin package independent from the data plane packages.
type Dependencies struct {
	Address string

	Ready      func() bool
	Stats      func() any
	Prometheus func(w nethttp.ResponseWriter)
	Clusters   func() any
	Listeners  func() any
	ConfigDump func() any
	ServerInfo func() any
	XDS        func() any
	Reporting  func() any
}

// Server is the admin HTTP server.
type Server struct {
	deps Dependencies
	srv  *nethttp.Server
	ln   net.Listener
}

// New creates the admin server. Start must be called to bind the socket.
// admin 对象的工厂/装配函数：把「依赖回调 + 路由表 + HTTP 服务器配置」组装成一个 *Server 返回
func New(deps Dependencies) *Server {
	mux := nethttp.NewServeMux() // 按路径找 handler 的路由表（multiplexer）
	s := &Server{deps: deps}

	mux.HandleFunc("/ready", func(w nethttp.ResponseWriter, _ *nethttp.Request) {
		if deps.Ready == nil || deps.Ready() {
			w.WriteHeader(nethttp.StatusOK)
			_, _ = w.Write([]byte("LIVE\n"))
			return
		}
		w.WriteHeader(nethttp.StatusServiceUnavailable)
		_, _ = w.Write([]byte("NOT READY\n"))
	})
	mux.HandleFunc("/stats", func(w nethttp.ResponseWriter, _ *nethttp.Request) {
		writeJSON(w, deps.Stats)
	})
	promHandler := func(w nethttp.ResponseWriter, _ *nethttp.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		if deps.Prometheus != nil {
			deps.Prometheus(w)
		}
	}
	mux.HandleFunc("/stats/prometheus", promHandler)
	mux.HandleFunc("/metrics", promHandler)
	mux.HandleFunc("/clusters", func(w nethttp.ResponseWriter, _ *nethttp.Request) {
		writeJSON(w, deps.Clusters)
	})
	mux.HandleFunc("/listeners", func(w nethttp.ResponseWriter, _ *nethttp.Request) {
		writeJSON(w, deps.Listeners)
	})
	mux.HandleFunc("/config_dump", func(w nethttp.ResponseWriter, _ *nethttp.Request) {
		writeJSON(w, deps.ConfigDump)
	})
	mux.HandleFunc("/server_info", func(w nethttp.ResponseWriter, _ *nethttp.Request) {
		writeJSON(w, deps.ServerInfo)
	})
	mux.HandleFunc("/xds", func(w nethttp.ResponseWriter, _ *nethttp.Request) {
		writeJSON(w, deps.XDS)
	})
	mux.HandleFunc("/reporting", func(w nethttp.ResponseWriter, _ *nethttp.Request) {
		writeJSON(w, deps.Reporting)
	})
	mux.HandleFunc("/", func(w nethttp.ResponseWriter, _ *nethttp.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		fmt.Fprintln(w, "go-voy admin")
		fmt.Fprintln(w, "  /ready /stats /clusters /listeners /config_dump /server_info /xds /reporting")
	})

	s.srv = &nethttp.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	return s
}

// Start binds the admin address and serves in the background.
func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.deps.Address) // 监听tcp的端口9901
	if err != nil {
		return fmt.Errorf("admin: listen %s: %w", s.deps.Address, err)
	}
	s.ln = ln
	go func() {
		_ = s.srv.Serve(ln) //解析 HTTP → 交给 mux 分发，等 handler 进行处理
	}()
	return nil
}

// Close gracefully shuts down the admin server.
func (s *Server) Close(ctx context.Context) error {
	if s.srv == nil {
		return nil
	}
	return s.srv.Shutdown(ctx)
}

func writeJSON(w nethttp.ResponseWriter, fn func() any) {
	w.Header().Set("Content-Type", "application/json")
	if fn == nil {
		_, _ = w.Write([]byte("null\n"))
		return
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(fn())
}
