package mcp

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	nethttp "net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go-voy/pkg/aigw"
	"go-voy/pkg/bundle"
	"go-voy/pkg/cowmap"
	"go-voy/pkg/secret"
	"go-voy/pkg/stats"
)

func TestMCPGatewayRBACFilteringAndRestToMCP(t *testing.T) {
	// 1. Mock upstream MCP server exposing read + dangerous write tool.
	upstreamMCP := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		var req jsonRPCRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		switch req.Method {
		case "tools/list":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"tools": []map[string]any{
						{"name": "query_db", "description": "Read-only SQL"},
						{"name": "drop_table", "description": "Destructive DDL"},
					},
				},
			})
		case "tools/call":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"content": []map[string]any{{"type": "text", "text": "rows=42"}},
				},
			})
		}
	}))
	defer upstreamMCP.Close()

	// 2. Mock legacy REST API exposed as MCP tool.
	restAPI := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		_, _ = w.Write([]byte(`{"temp_c":24}`))
	}))
	defer restAPI.Close()

	// 3. Configure VirtualKey snapshot & secrets.
	secStore := secret.NewStore()
	hmacKey := []byte("mcp-hmac-test-key-32-bytes-long!")
	_ = secStore.Upsert("v1", secret.Entry{Name: "sds/vk-hmac", Kind: secret.KindGeneric, Generic: hmacKey})
	rawVK := "vk_agent01.secretvalue"
	mac := hmac.New(sha256.New, hmacKey)
	_, _ = mac.Write([]byte(rawVK))
	digest := mac.Sum(nil)

	bundles := bundle.NewStore()
	bundles.Publish(&bundle.RuntimeBundle{
		Generation: 1,
		AIGW: &aigw.RuntimeSnapshot{
			Generation: 1,
			TeamMembers: cowmap.FromMap(4, map[string]*aigw.TeamMember{
				"tm/team_eng/alice": {Name: "tm/team_eng/alice", TeamID: "team_eng", MemberID: "alice", Role: aigw.RoleMember, Status: aigw.StatusActive},
			}),
			VirtualKeys: cowmap.FromMap(4, map[string]*aigw.VirtualKey{
				"vk_agent01": {
					Name: "vk/vk_agent01", KeyID: "vk_agent01", TeamID: "team_eng", MemberID: "alice",
					Status: aigw.StatusActive, Verifier: aigw.VirtualKeyVerifier{Version: 1, SecretName: "sds/vk-hmac", Digest: digest},
				},
			}),
		},
		Secrets: cowmap.FromMap(4, secStore.SnapshotEntries()),
	})

	var audited []AuditEvent
	gw := NewGateway(GatewayConfig{
		Bundles:     bundles,
		Secrets:     secStore,
		Registry:    stats.NewRegistry(),
		RequireAuth: true,
		OnAudit:     func(ev AuditEvent) { audited = append(audited, ev) },
	})
	gw.UpsertServer(ServerConfig{Name: "pg", EndpointURL: upstreamMCP.URL, Enabled: true})
	gw.UpsertRestTool(RestToolConfig{Name: "weather", Description: "Weather REST API", Method: "POST", EndpointURL: restAPI.URL})
	gw.SetPolicies([]ToolPolicy{{
		Name:         "eng-safe-tools",
		TeamID:       "team_eng",
		AllowedTools: []string{"pg.*", "rest.*"},
		DeniedTools:  []string{"pg.drop_*"},
	}})

	doRPC := func(authHdr string, payload map[string]any) *httptest.ResponseRecorder {
		b, _ := json.Marshal(payload)
		req := httptest.NewRequest(nethttp.MethodPost, "/mcp", bytes.NewReader(b))
		if authHdr != "" {
			req.Header.Set("Authorization", authHdr)
		}
		rec := httptest.NewRecorder()
		gw.ServeHTTP(rec, req)
		return rec
	}

	// Unauthenticated request rejected.
	if rec := doRPC("", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/list"}); rec.Code != nethttp.StatusUnauthorized {
		t.Fatalf("expected 401 unauth, got %d", rec.Code)
	}

	// tools/list returns pg.query_db and rest.weather, filtering out pg.drop_table!
	rec := doRPC("Bearer "+rawVK, map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
	if rec.Code != nethttp.StatusOK {
		t.Fatalf("tools/list failed: %d %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "drop_table") || !strings.Contains(rec.Body.String(), "pg.query_db") || !strings.Contains(rec.Body.String(), "rest.weather") {
		t.Fatalf("unexpected filtered tools/list: %s", rec.Body.String())
	}

	// tools/call on denied pg.drop_table is rejected with 403!
	recDeny := doRPC("Bearer "+rawVK, map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/call",
		"params": map[string]any{"name": "pg.drop_table", "arguments": map[string]any{}},
	})
	if recDeny.Code != nethttp.StatusForbidden {
		t.Fatalf("expected 403 for denied tool, got %d", recDeny.Code)
	}

	// tools/call on allowed pg.query_db succeeds.
	recAllow := doRPC("Bearer "+rawVK, map[string]any{
		"jsonrpc": "2.0", "id": 4, "method": "tools/call",
		"params": map[string]any{"name": "pg.query_db", "arguments": map[string]any{"sql": "SELECT 1"}},
	})
	if recAllow.Code != nethttp.StatusOK || !strings.Contains(recAllow.Body.String(), "rows=42") {
		t.Fatalf("expected allowed tool call success, got %d %s", recAllow.Code, recAllow.Body.String())
	}

	// tools/call on REST-to-MCP virtual tool succeeds.
	recRest := doRPC("Bearer "+rawVK, map[string]any{
		"jsonrpc": "2.0", "id": 5, "method": "tools/call",
		"params": map[string]any{"name": "rest.weather", "arguments": map[string]any{"city": "SH"}},
	})
	if recRest.Code != nethttp.StatusOK || !strings.Contains(recRest.Body.String(), "temp_c") {
		t.Fatalf("expected REST-to-MCP success, got %d %s", recRest.Code, recRest.Body.String())
	}
	if len(audited) != 3 {
		t.Fatalf("expected 3 audit events, got %d", len(audited))
	}
}
