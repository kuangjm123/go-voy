package aigwfilter

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"go-voy/pkg/aigw"
	"go-voy/pkg/bundle"
	"go-voy/pkg/config"
	"go-voy/pkg/cowmap"
	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/router"
	"go-voy/pkg/secret"
	"go-voy/pkg/stats"
)

func buildModelsTestFixture(t *testing.T, allowedModels []string) (voyhttp.FilterFactory, *bundle.Store, string) {
	t.Helper()
	hmacSecret := []byte("0123456789abcdef0123456789abcdef")
	rawToken := "vk_models1.secret99999"
	mac := hmac.New(sha256.New, hmacSecret)
	mac.Write([]byte(rawToken))
	digest := mac.Sum(nil)

	prov, err := router.NewProvider(&config.RouteConfig{
		Name: "ai_routes",
		VirtualHosts: []config.VirtualHost{{
			Name:    "default",
			Domains: []string{"*"},
			Routes: []config.Route{{
				Name:  "chat",
				Match: config.RouteMatch{Prefix: "/v1"},
				Route: config.RouteAction{
					AI: &config.AIRouteConfig{
						ProviderPool: "pool/deepseek",
						ModelRoutes: []config.ModelRoute{
							{Model: "deepseek-reasoner", ProviderPool: "pool/deepseek"},
							{Model: "openai/gpt-5.4", ProviderPool: "pool/openai"},
							{Model: "dall-e-3", ProviderPool: "pool/openai"},
							{Model: "sora-2", ProviderPool: "pool/openai"},
						},
					},
				},
			}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	bundles := bundle.NewStore()
	bundles.Publish(&bundle.RuntimeBundle{
		Generation: 1,
		Routes:     cowmap.FromMap(4, map[string]*router.Provider{"ai_routes": prov}),
		AIGW: &aigw.RuntimeSnapshot{
			Generation: 1,
			TeamMembers: cowmap.FromMap(4, map[string]*aigw.TeamMember{
				"tm/team_a/alice": {TeamID: "team_a", MemberID: "alice", Role: aigw.RoleMember, Status: aigw.StatusActive},
			}),
			VirtualKeys: cowmap.FromMap(4, map[string]*aigw.VirtualKey{
				"vk_models1": {
					KeyID:         "vk_models1",
					TeamID:        "team_a",
					MemberID:      "alice",
					Status:        aigw.StatusActive,
					Verifier:      aigw.VirtualKeyVerifier{Version: 1, SecretName: "sds/vk-hmac-v1", Digest: digest},
					AllowedModels: allowedModels,
					AllowedRoutes: []string{"*"},
				},
			}),
			Pools: cowmap.FromMap(4, map[string]*aigw.ProviderPool{
				"pool/deepseek": {
					Name:    "pool/deepseek",
					Targets: []aigw.ProviderTarget{{Name: "k1", Cluster: "deepseek-prod", Enabled: true}},
				},
				"pool/openai": {
					Name:    "pool/openai",
					Targets: []aigw.ProviderTarget{{Name: "k1", Cluster: "openai-prod", Enabled: true}},
				},
			}),
			ProviderClusters: cowmap.FromMap(4, map[string]aigw.ProviderClusterInfo{
				"deepseek-prod": {Cluster: "deepseek-prod", Provider: "deepseek", APIStyle: "API_STYLE_OPENAI_CHAT_COMPLETIONS"},
				"openai-prod":   {Cluster: "openai-prod", Provider: "openai", APIStyle: "API_STYLE_OPENAI_RESPONSES"},
			}),
		},
		Secrets: cowmap.FromMap(4, map[string]*secret.Entry{
			"sds/vk-hmac-v1": {Name: "sds/vk-hmac-v1", Kind: secret.KindGeneric, Generic: hmacSecret},
		}),
	})

	fac := NewFactory(Dependencies{
		NodeID:          "node-1",
		RouteConfigName: "ai_routes",
		Bundles:         bundles,
		Metrics:         aigw.NewMetrics(stats.NewRegistry()),
		RequireAuth:     true,
	})
	return fac, bundles, rawToken
}

func runModelReq(fac voyhttp.FilterFactory, method, path string, hdrs voyhttp.HeaderMap, body []byte) *voyhttp.StreamContext {
	flt := fac()
	defer flt.OnDestroy()
	if hdrs == nil {
		hdrs = voyhttp.HeaderMap{}
	}
	ctx := &voyhttp.StreamContext{
		Context: context.Background(),
		Request: &voyhttp.Request{
			Method:  method,
			Path:    path,
			Headers: hdrs,
			Body:    body,
		},
	}
	endStream := len(body) == 0
	st := flt.DecodeHeaders(ctx, hdrs, endStream)
	if st == voyhttp.ContinueHeaders && len(body) > 0 {
		flt.DecodeData(ctx, body, true)
	}
	return ctx
}

func TestModelsRootAliasQueryParamsSchemaAndETag304(t *testing.T) {
	fac, _, tok := buildModelsTestFixture(t, []string{"*"})

	// 1. Root GET /models (without /v1) and query param ?limit=100 must both work!
	for _, path := range []string{"/models", "/v1/models?limit=100"} {
		hdrs := voyhttp.HeaderMap{}
		hdrs.Set("Authorization", "Bearer "+tok)
		ctx := runModelReq(fac, http.MethodGet, path, hdrs, nil)
		if ctx.Response == nil || ctx.Response.StatusCode != 200 {
			t.Fatalf("%s: expected 200, got %+v", path, ctx.Response)
		}
		if ctx.Response.Headers.Get("Cache-Control") != "private, no-cache" {
			t.Fatalf("%s: missing private Cache-Control: %+v", path, ctx.Response.Headers)
		}
		etag := ctx.Response.Headers.Get("ETag")
		if !strings.HasPrefix(etag, `"ml-`) {
			t.Fatalf("%s: unexpected ETag %q", path, etag)
		}

		var env struct {
			Object  string           `json:"object"`
			HasMore bool             `json:"has_more"`
			FirstID string           `json:"first_id"`
			LastID  string           `json:"last_id"`
			Data    []map[string]any `json:"data"`
		}
		if err := json.Unmarshal(ctx.Response.Body, &env); err != nil {
			t.Fatalf("%s: decode: %v", path, err)
		}
		// Default kind=chat must hide dall-e-3 (image) and sora-2 (video).
		if env.Object != "list" || env.HasMore || len(env.Data) != 2 {
			t.Fatalf("%s: expected 2 chat models, got %+v", path, env)
		}
		if env.FirstID != "deepseek-reasoner" || env.LastID != "openai/gpt-5.4" {
			t.Fatalf("%s: unexpected first/last IDs: %q / %q", path, env.FirstID, env.LastID)
		}
		first := env.Data[0]
		if first["type"] != "model" || first["owned_by"] != "deepseek" || first["tool_call"] != true || first["reasoning"] != true {
			t.Fatalf("%s: expected rich OpenAI+Anthropic fields, got %+v", path, first)
		}

		// 2. Weak If-None-Match (W/ prefix) must return 304 Not Modified.
		h304 := voyhttp.HeaderMap{}
		h304.Set("Authorization", "Bearer "+tok)
		h304.Set("If-None-Match", "W/"+etag)
		ctx304 := runModelReq(fac, http.MethodGet, path, h304, nil)
		if ctx304.Response == nil || ctx304.Response.StatusCode != http.StatusNotModified {
			t.Fatalf("%s: expected 304 on weak ETag match, got %+v", path, ctx304.Response)
		}
	}

	// 3. ?kind=all returns chat + image + video; ?kind=bogus returns 400.
	hdrs := voyhttp.HeaderMap{}
	hdrs.Set("Authorization", "Bearer "+tok)
	ctxAll := runModelReq(fac, http.MethodGet, "/v1/models?kind=all", hdrs, nil)
	var envAll struct {
		Data []map[string]any `json:"data"`
	}
	_ = json.Unmarshal(ctxAll.Response.Body, &envAll)
	if len(envAll.Data) != 4 {
		t.Fatalf("expected 4 models for kind=all, got %d", len(envAll.Data))
	}
	ctxBad := runModelReq(fac, http.MethodGet, "/v1/models?kind=bogus", hdrs, nil)
	if ctxBad.Response.StatusCode != 400 {
		t.Fatalf("expected 400 for invalid kind, got %d", ctxBad.Response.StatusCode)
	}

	// 4. Cherry Studio User-Agent receives all kinds by default.
	hCherry := voyhttp.HeaderMap{}
	hCherry.Set("Authorization", "Bearer "+tok)
	hCherry.Set("User-Agent", "CherryStudio/1.2.3")
	ctxCherry := runModelReq(fac, http.MethodGet, "/v1/models", hCherry, nil)
	var envCherry struct {
		Data []map[string]any `json:"data"`
	}
	_ = json.Unmarshal(ctxCherry.Response.Body, &envCherry)
	if len(envCherry.Data) != 4 {
		t.Fatalf("expected 4 models for CherryStudio UA, got %d", len(envCherry.Data))
	}

	// 5. ?format=text returns plain text one ID per line.
	ctxTxt := runModelReq(fac, http.MethodGet, "/v1/models?format=text", hdrs, nil)
	if !strings.HasPrefix(ctxTxt.Response.Headers.Get("Content-Type"), "text/plain") {
		t.Fatalf("expected text/plain content type, got %q", ctxTxt.Response.Headers.Get("Content-Type"))
	}
	if strings.TrimSpace(string(ctxTxt.Response.Body)) != "deepseek-reasoner\nopenai/gpt-5.4" {
		t.Fatalf("unexpected text body: %q", string(ctxTxt.Response.Body))
	}
}

func TestSingleModelSlashIDAndMultiProtocolEndpoints(t *testing.T) {
	fac, _, tok := buildModelsTestFixture(t, []string{"*"})
	hdrs := voyhttp.HeaderMap{}
	hdrs.Set("Authorization", "Bearer "+tok)

	// 1. Single model lookup with slash in ID (/v1/models/openai/gpt-5.4) + 404 unknown.
	ctxOne := runModelReq(fac, http.MethodGet, "/v1/models/openai/gpt-5.4", hdrs, nil)
	if ctxOne.Response.StatusCode != 200 {
		t.Fatalf("expected 200 for /v1/models/openai/gpt-5.4, got %+v", ctxOne.Response)
	}
	var one map[string]any
	_ = json.Unmarshal(ctxOne.Response.Body, &one)
	if one["id"] != "openai/gpt-5.4" || one["owned_by"] != "openai" {
		t.Fatalf("unexpected single model payload: %+v", one)
	}
	ctx404 := runModelReq(fac, http.MethodGet, "/v1/models/non-existent", hdrs, nil)
	if ctx404.Response.StatusCode != 404 {
		t.Fatalf("expected 404 for unknown model, got %d", ctx404.Response.StatusCode)
	}

	// 2. Gemini GET /v1beta/models.
	ctxGem := runModelReq(fac, http.MethodGet, "/v1beta/models", hdrs, nil)
	if ctxGem.Response.StatusCode != 200 {
		t.Fatalf("expected 200 for /v1beta/models, got %+v", ctxGem.Response)
	}
	var gem struct {
		Models []struct {
			Name string `json:"name"`
		} `json:"models"`
	}
	_ = json.Unmarshal(ctxGem.Response.Body, &gem)
	if len(gem.Models) != 2 || gem.Models[0].Name != "models/deepseek-reasoner" {
		t.Fatalf("unexpected gemini models: %+v", gem)
	}

	// 3. Ollama GET /api/version, GET /api/tags, POST /api/show (with :latest suffix).
	ctxVer := runModelReq(fac, http.MethodGet, "/api/version", nil, nil)
	if ctxVer.Response.StatusCode != 200 || !strings.Contains(string(ctxVer.Response.Body), ollamaVersion) {
		t.Fatalf("unexpected /api/version: %+v", ctxVer.Response)
	}
	ctxTags := runModelReq(fac, http.MethodGet, "/api/tags", hdrs, nil)
	if ctxTags.Response.StatusCode != 200 || !strings.Contains(string(ctxTags.Response.Body), "deepseek-reasoner") {
		t.Fatalf("unexpected /api/tags: %+v", ctxTags.Response)
	}
	ctxShow := runModelReq(fac, http.MethodPost, "/api/show", hdrs, []byte(`{"model":"deepseek-reasoner:latest"}`))
	if ctxShow.Response.StatusCode != 200 {
		t.Fatalf("expected 200 for /api/show, got %+v", ctxShow.Response)
	}
	var show map[string]any
	_ = json.Unmarshal(ctxShow.Response.Body, &show)
	if _, ok := show["model_info"].(map[string]any); !ok {
		t.Fatalf("expected model_info in /api/show response: %+v", show)
	}
}

func TestModelsLongPollWakesOnRouteSwap(t *testing.T) {
	fac, bundles, tok := buildModelsTestFixture(t, []string{"*"})

	// Initial fetch to grab ETag.
	hdrs := voyhttp.HeaderMap{}
	hdrs.Set("Authorization", "Bearer "+tok)
	initCtx := runModelReq(fac, http.MethodGet, "/v1/models", hdrs, nil)
	initETag := initCtx.Response.Headers.Get("ETag")

	// Start long-poll waiting up to 3s; publish updated bundle after 100ms.
	go func() {
		time.Sleep(100 * time.Millisecond)
		nextProv, _ := router.NewProvider(&config.RouteConfig{
			Name: "ai_routes",
			VirtualHosts: []config.VirtualHost{{
				Name:    "default",
				Domains: []string{"*"},
				Routes: []config.Route{{
					Name:  "chat",
					Match: config.RouteMatch{Prefix: "/v1"},
					Route: config.RouteAction{
						AI: &config.AIRouteConfig{
							ProviderPool: "pool/deepseek",
							ModelRoutes: []config.ModelRoute{
								{Model: "deepseek-v4-pro", ProviderPool: "pool/deepseek"},
							},
						},
					},
				}},
			}},
		})
		prev := bundles.Load()
		bundles.Publish(&bundle.RuntimeBundle{
			Generation: prev.Generation + 1,
			Routes:     prev.Routes.Apply(map[string]*router.Provider{"ai_routes": nextProv}, nil),
			AIGW:       prev.AIGW,
			Clusters:   prev.Clusters,
			Secrets:    prev.Secrets,
		})
	}()

	waitHdrs := voyhttp.HeaderMap{}
	waitHdrs.Set("Authorization", "Bearer "+tok)
	waitHdrs.Set("If-None-Match", initETag)
	waitHdrs.Set("X-Models-Wait", "3")

	start := time.Now()
	ctxWait := runModelReq(fac, http.MethodGet, "/v1/models", waitHdrs, nil)
	elapsed := time.Since(start)
	if ctxWait.Response.StatusCode != 200 {
		t.Fatalf("expected 200 on long-poll change, got %+v", ctxWait.Response)
	}
	if !strings.Contains(string(ctxWait.Response.Body), "deepseek-v4-pro") {
		t.Fatalf("expected new model in long-poll response, got %s", string(ctxWait.Response.Body))
	}
	if elapsed > 2*time.Second {
		t.Fatalf("long-poll took too long (%v); expected immediate wake after route swap", elapsed)
	}
}
