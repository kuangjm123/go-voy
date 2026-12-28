// Package mcp implements a native Model Context Protocol (MCP) Gateway for
// go-voy, providing unified JSON-RPC 2.0 Streamable HTTP proxying across
// multiple upstream MCP servers, VirtualKey/Team/Role-based tools/list
// filtering and tools/call authorization, REST-to-MCP virtual tool exposure,
// per-tool metrics, and audit hooks.
package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	nethttp "net/http"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"go-voy/pkg/aigw"
	"go-voy/pkg/bundle"
	"go-voy/pkg/secret"
	"go-voy/pkg/stats"
)

// ServerConfig configures one upstream MCP server reachable over Streamable HTTP.
type ServerConfig struct {
	Name             string            `json:"name" yaml:"name"`
	EndpointURL      string            `json:"endpoint_url" yaml:"endpoint_url"`
	CredentialSecret string            `json:"credential_secret,omitempty" yaml:"credential_secret,omitempty"`
	AuthHeader       string            `json:"auth_header,omitempty" yaml:"auth_header,omitempty"` // default: Authorization
	AuthPrefix       string            `json:"auth_prefix,omitempty" yaml:"auth_prefix,omitempty"` // default: "Bearer "
	Headers          map[string]string `json:"headers,omitempty" yaml:"headers,omitempty"`
	Timeout          time.Duration     `json:"timeout,omitempty" yaml:"timeout,omitempty"`
	Enabled          bool              `json:"enabled" yaml:"enabled"`
}

// RestToolConfig exposes a conventional REST endpoint as a first-class MCP tool.
type RestToolConfig struct {
	Name             string            `json:"name" yaml:"name"`
	Description      string            `json:"description" yaml:"description"`
	InputSchema      json.RawMessage   `json:"input_schema" yaml:"input_schema"`
	Method           string            `json:"method" yaml:"method"` // GET, POST, PUT, DELETE
	EndpointURL      string            `json:"endpoint_url" yaml:"endpoint_url"`
	CredentialSecret string            `json:"credential_secret,omitempty" yaml:"credential_secret,omitempty"`
	Headers          map[string]string `json:"headers,omitempty" yaml:"headers,omitempty"`
	Timeout          time.Duration     `json:"timeout,omitempty" yaml:"timeout,omitempty"`
}

// ToolPolicy governs which MCP tools (exact name or glob pattern like "db.*")
// a team, role, or virtual key may discover and invoke.
type ToolPolicy struct {
	Name         string   `json:"name" yaml:"name"`
	TeamID       string   `json:"team_id,omitempty" yaml:"team_id,omitempty"` // empty = matches all teams
	Role         string   `json:"role,omitempty" yaml:"role,omitempty"`       // e.g. ROLE_ADMIN; empty = all roles
	VirtualKeyID string   `json:"virtual_key_id,omitempty" yaml:"virtual_key_id,omitempty"`
	AllowedTools []string `json:"allowed_tools,omitempty" yaml:"allowed_tools,omitempty"` // e.g. ["github.*", "rest.weather"] or ["*"]
	DeniedTools  []string `json:"denied_tools,omitempty" yaml:"denied_tools,omitempty"`   // deny always takes precedence
}

// AuditEvent captures one MCP governance decision / invocation.
type AuditEvent struct {
	OccurredAt   time.Time
	TeamID       string
	MemberID     string
	VirtualKeyID string
	Method       string
	ToolName     string
	ServerName   string
	Allowed      bool
	Duration     time.Duration
	Error        string
}

// GatewayConfig bundles MCP gateway dependencies.
type GatewayConfig struct {
	Bundles     *bundle.Store
	Secrets     *secret.Store
	Registry    *stats.Registry
	HTTPClient  *nethttp.Client
	RequireAuth bool
	OnAudit     func(AuditEvent)
}

// Gateway serves MCP JSON-RPC 2.0 over HTTP with multi-server federation and
// per-caller RBAC filtering.
type Gateway struct {
	cfg        GatewayConfig
	httpClient *nethttp.Client
	scope      *stats.Scope

	mu        sync.RWMutex
	servers   map[string]ServerConfig
	restTools map[string]RestToolConfig
	policies  []ToolPolicy
}

// NewGateway constructs an MCP Gateway.
func NewGateway(cfg GatewayConfig) *Gateway {
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &nethttp.Client{Timeout: 30 * time.Second}
	}
	var sc *stats.Scope
	if cfg.Registry != nil {
		sc = cfg.Registry.Scope("aigw.mcp.")
	}
	return &Gateway{
		cfg:        cfg,
		httpClient: hc,
		scope:      sc,
		servers:    make(map[string]ServerConfig),
		restTools:  make(map[string]RestToolConfig),
	}
}

// UpsertServer registers or updates an upstream MCP server.
func (g *Gateway) UpsertServer(s ServerConfig) {
	g.mu.Lock()
	g.servers[s.Name] = s
	g.mu.Unlock()
}

// UpsertRestTool registers or updates a REST-to-MCP virtual tool.
func (g *Gateway) UpsertRestTool(t RestToolConfig) {
	g.mu.Lock()
	g.restTools[t.Name] = t
	g.mu.Unlock()
}

// SetPolicies replaces the active RBAC tool policy set atomically.
func (g *Gateway) SetPolicies(policies []ToolPolicy) {
	g.mu.Lock()
	g.policies = append([]ToolPolicy(nil), policies...)
	g.mu.Unlock()
}

type jsonRPCRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type jsonRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *jsonRPCError   `json:"error,omitempty"`
}

type jsonRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type mcpTool struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"inputSchema,omitempty"`
}

// ServeHTTP handles MCP Streamable HTTP JSON-RPC 2.0 requests (POST /mcp).
func (g *Gateway) ServeHTTP(w nethttp.ResponseWriter, r *nethttp.Request) {
	if r.Method != nethttp.MethodPost {
		w.WriteHeader(nethttp.StatusMethodNotAllowed)
		return
	}

	var id *aigw.RequestIdentity
	var authErr *aigw.AuthError
	var needAuth bool
	ready := false
	if g.cfg.Bundles != nil {
		if b := g.cfg.Bundles.Load(); b != nil && b.AIGW != nil {
			ready = true
			if g.cfg.RequireAuth || b.AIGW.VirtualKeys.Len() > 0 {
				needAuth = true
				var secLookup aigw.SecretLookup = b
				if b.Secrets.Len() == 0 && g.cfg.Secrets != nil {
					secLookup = g.cfg.Secrets
				}
				_, reqID, err := aigw.AuthenticateVirtualKeyHeaders(b.AIGW, secLookup, r.Header.Get("Authorization"), r.Header.Get("X-Api-Key"))
				if err != nil {
					authErr = err
				} else {
					id = &reqID
				}
			}
		}
	}
	if g.cfg.RequireAuth && !ready {
		writeRPCError(w, nethttp.StatusServiceUnavailable, nil, -32000, "gateway snapshot warming")
		return
	}
	if needAuth && authErr != nil {
		writeRPCError(w, authErr.StatusCode, nil, -32001, authErr.Message)
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err != nil {
		writeRPCError(w, nethttp.StatusBadRequest, nil, -32700, "read request body failed")
		return
	}
	var rpcReq jsonRPCRequest
	if err := json.Unmarshal(body, &rpcReq); err != nil || rpcReq.Method == "" {
		writeRPCError(w, nethttp.StatusBadRequest, nil, -32600, "invalid JSON-RPC 2.0 request")
		return
	}

	start := time.Now()
	switch rpcReq.Method {
	case "initialize":
		writeRPCResult(w, rpcReq.ID, map[string]any{
			"protocolVersion": "2025-03-26",
			"capabilities": map[string]any{
				"tools": map[string]any{"listChanged": true},
			},
			"serverInfo": map[string]any{
				"name":    "go-voy-mcp-gateway",
				"version": "1.0.0",
			},
		})
	case "tools/list":
		tools := g.handleToolsList(r.Context(), id)
		writeRPCResult(w, rpcReq.ID, map[string]any{"tools": tools})
	case "tools/call":
		var params struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(rpcReq.Params, &params); err != nil {
			writeRPCError(w, nethttp.StatusBadRequest, rpcReq.ID, -32602, "tools/call requires valid params")
			return
		}
		params.Name = strings.TrimSpace(params.Name)
		if params.Name == "" {
			writeRPCError(w, nethttp.StatusBadRequest, rpcReq.ID, -32602, "tools/call requires params.name")
			return
		}
		if !g.isToolAllowed(id, params.Name) {
			g.emitAudit(id, "tools/call", params.Name, "", false, time.Since(start), "tool_forbidden")
			g.recordMetric("call_denied_total")
			writeRPCError(w, nethttp.StatusForbidden, rpcReq.ID, -32003, fmt.Sprintf("tool %q is not authorized for caller", params.Name))
			return
		}
		result, srvName, callErr := g.handleToolsCall(r.Context(), params.Name, params.Arguments)
		if callErr != nil {
			g.emitAudit(id, "tools/call", params.Name, srvName, true, time.Since(start), callErr.Error())
			g.recordMetric("call_error_total")
			writeRPCError(w, nethttp.StatusBadGateway, rpcReq.ID, -32004, callErr.Error())
			return
		}
		g.emitAudit(id, "tools/call", params.Name, srvName, true, time.Since(start), "")
		g.recordMetric("call_success_total")
		writeRPCResult(w, rpcReq.ID, result)
	default:
		writeRPCError(w, nethttp.StatusNotFound, rpcReq.ID, -32601, fmt.Sprintf("method %q not supported", rpcReq.Method))
	}
}

func (g *Gateway) handleToolsList(ctx context.Context, id *aigw.RequestIdentity) []mcpTool {
	g.mu.RLock()
	srvs := make([]ServerConfig, 0, len(g.servers))
	for _, s := range g.servers {
		if s.Enabled {
			srvs = append(srvs, s)
		}
	}
	rtools := make([]RestToolConfig, 0, len(g.restTools))
	for _, rt := range g.restTools {
		rtools = append(rtools, rt)
	}
	g.mu.RUnlock()

	out := make([]mcpTool, 0)
	for _, srv := range srvs {
		raw, err := g.callUpstreamRPC(ctx, srv, jsonRPCRequest{
			JSONRPC: "2.0",
			ID:      json.RawMessage(`"list"`),
			Method:  "tools/list",
		})
		if err != nil {
			continue // degrade gracefully if one MCP server is temporarily unreachable
		}
		var resp struct {
			Result struct {
				Tools []mcpTool `json:"tools"`
			} `json:"result"`
		}
		if json.Unmarshal(raw, &resp) != nil {
			continue
		}
		for _, t := range resp.Result.Tools {
			fqName := srv.Name + "." + t.Name
			if !g.isToolAllowed(id, fqName) {
				continue
			}
			t.Name = fqName
			out = append(out, t)
		}
	}
	for _, rt := range rtools {
		fqName := "rest." + rt.Name
		if !g.isToolAllowed(id, fqName) {
			continue
		}
		schema := rt.InputSchema
		if len(schema) == 0 {
			schema = json.RawMessage(`{"type":"object","properties":{}}`)
		}
		out = append(out, mcpTool{
			Name:        fqName,
			Description: rt.Description,
			InputSchema: schema,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (g *Gateway) handleToolsCall(ctx context.Context, fqName string, args json.RawMessage) (any, string, error) {
	prefix, toolName, ok := strings.Cut(fqName, ".")
	if !ok || prefix == "" || toolName == "" {
		return nil, "", fmt.Errorf("invalid tool name %q: expected <server>.<tool>", fqName)
	}
	if prefix == "rest" {
		g.mu.RLock()
		rt, exists := g.restTools[toolName]
		g.mu.RUnlock()
		if !exists {
			return nil, "rest", fmt.Errorf("rest tool %q not found", toolName)
		}
		res, err := g.invokeRestTool(ctx, rt, args)
		return res, "rest", err
	}
	g.mu.RLock()
	srv, exists := g.servers[prefix]
	g.mu.RUnlock()
	if !exists || !srv.Enabled {
		return nil, prefix, fmt.Errorf("mcp server %q not found or disabled", prefix)
	}
	paramsBytes, _ := json.Marshal(map[string]any{
		"name":      toolName,
		"arguments": json.RawMessage(nonEmptyJSON(args)),
	})
	raw, err := g.callUpstreamRPC(ctx, srv, jsonRPCRequest{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`"call"`),
		Method:  "tools/call",
		Params:  paramsBytes,
	})
	if err != nil {
		return nil, prefix, err
	}
	var rpcResp struct {
		Result any           `json:"result"`
		Error  *jsonRPCError `json:"error"`
	}
	if err := json.Unmarshal(raw, &rpcResp); err != nil {
		return nil, prefix, err
	}
	if rpcResp.Error != nil {
		return nil, prefix, errors.New(rpcResp.Error.Message)
	}
	return rpcResp.Result, prefix, nil
}

func (g *Gateway) invokeRestTool(ctx context.Context, rt RestToolConfig, args json.RawMessage) (any, error) {
	timeout := rt.Timeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	method := strings.ToUpper(strings.TrimSpace(rt.Method))
	if method == "" {
		method = nethttp.MethodPost
	}
	var body io.Reader
	if method != nethttp.MethodGet && method != nethttp.MethodHead {
		body = bytes.NewReader(nonEmptyJSON(args))
	}
	req, err := nethttp.NewRequestWithContext(reqCtx, method, rt.EndpointURL, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range rt.Headers {
		req.Header.Set(k, v)
	}
	if rt.CredentialSecret != "" {
		if g.cfg.Secrets == nil {
			return nil, fmt.Errorf("rest tool %q: secret store unavailable for %q", rt.Name, rt.CredentialSecret)
		}
		sec, _, ok := g.cfg.Secrets.GetGeneric(rt.CredentialSecret)
		if !ok || len(sec) == 0 {
			return nil, fmt.Errorf("rest tool %q: credential secret %q not found", rt.Name, rt.CredentialSecret)
		}
		req.Header.Set("Authorization", "Bearer "+strings.TrimRight(string(sec), "\r\n"))
	}
	resp, err := g.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"isError": resp.StatusCode >= 400,
		"content": []map[string]any{{
			"type": "text",
			"text": string(raw),
		}},
	}, nil
}

func (g *Gateway) callUpstreamRPC(ctx context.Context, srv ServerConfig, rpcReq jsonRPCRequest) ([]byte, error) {
	timeout := srv.Timeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	payload, err := json.Marshal(rpcReq)
	if err != nil {
		return nil, err
	}
	req, err := nethttp.NewRequestWithContext(reqCtx, nethttp.MethodPost, srv.EndpointURL, bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	for k, v := range srv.Headers {
		req.Header.Set(k, v)
	}
	if srv.CredentialSecret != "" {
		if g.cfg.Secrets == nil {
			return nil, fmt.Errorf("mcp upstream %q: secret store unavailable for %q", srv.Name, srv.CredentialSecret)
		}
		sec, _, ok := g.cfg.Secrets.GetGeneric(srv.CredentialSecret)
		if !ok || len(sec) == 0 {
			return nil, fmt.Errorf("mcp upstream %q: credential secret %q not found", srv.Name, srv.CredentialSecret)
		}
		hdr := srv.AuthHeader
		if hdr == "" {
			hdr = "Authorization"
		}
		pfx := srv.AuthPrefix
		if pfx == "" && strings.EqualFold(hdr, "Authorization") {
			pfx = "Bearer "
		}
		req.Header.Set(hdr, pfx+strings.TrimRight(string(sec), "\r\n"))
	}
	resp, err := g.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("mcp upstream %q status=%d: %s", srv.Name, resp.StatusCode, string(raw))
	}
	return raw, nil
}

func (g *Gateway) isToolAllowed(id *aigw.RequestIdentity, toolName string) bool {
	g.mu.RLock()
	policies := g.policies
	g.mu.RUnlock()
	if len(policies) == 0 {
		return true // open only when no tool policies are configured
	}
	allowed := false
	for _, p := range policies {
		if !policyMatchesCaller(p, id) {
			continue
		}
		for _, deny := range p.DeniedTools {
			if matchToolPattern(deny, toolName) {
				return false
			}
		}
		for _, allow := range p.AllowedTools {
			if matchToolPattern(allow, toolName) {
				allowed = true
			}
		}
	}
	return allowed
}

func policyMatchesCaller(p ToolPolicy, id *aigw.RequestIdentity) bool {
	if id == nil {
		return p.TeamID == "" && p.Role == "" && p.VirtualKeyID == ""
	}
	if p.TeamID != "" && p.TeamID != id.TeamID {
		return false
	}
	if p.Role != "" && !strings.EqualFold(p.Role, id.Role.String()) {
		return false
	}
	if p.VirtualKeyID != "" && p.VirtualKeyID != id.VirtualKeyID {
		return false
	}
	return true
}

func matchToolPattern(pattern, name string) bool {
	if pattern == "*" || pattern == name {
		return true
	}
	ok, _ := path.Match(pattern, name)
	return ok
}

func (g *Gateway) recordMetric(name string) {
	if g.scope != nil {
		g.scope.Counter(name).Inc()
	}
}

func (g *Gateway) emitAudit(id *aigw.RequestIdentity, method, toolName, serverName string, allowed bool, dur time.Duration, errStr string) {
	if g.cfg.OnAudit == nil {
		return
	}
	ev := AuditEvent{
		OccurredAt: time.Now().UTC(),
		Method:     method,
		ToolName:   toolName,
		ServerName: serverName,
		Allowed:    allowed,
		Duration:   dur,
		Error:      errStr,
	}
	if id != nil {
		ev.TeamID = id.TeamID
		ev.MemberID = id.MemberID
		ev.VirtualKeyID = id.VirtualKeyID
	}
	g.cfg.OnAudit(ev)
}

func nonEmptyJSON(raw json.RawMessage) []byte {
	if len(bytes.TrimSpace(raw)) == 0 {
		return []byte("{}")
	}
	return raw
}

func writeRPCResult(w nethttp.ResponseWriter, id json.RawMessage, result any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(nethttp.StatusOK)
	_ = json.NewEncoder(w).Encode(jsonRPCResponse{JSONRPC: "2.0", ID: id, Result: result})
}

func writeRPCError(w nethttp.ResponseWriter, httpStatus int, id json.RawMessage, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(httpStatus)
	_ = json.NewEncoder(w).Encode(jsonRPCResponse{
		JSONRPC: "2.0",
		ID:      id,
		Error:   &jsonRPCError{Code: code, Message: msg},
	})
}
