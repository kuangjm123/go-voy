package aigwfilter

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"go-voy/pkg/aigw"
	"go-voy/pkg/aigw/codec"
	"go-voy/pkg/bundle"
	"go-voy/pkg/config"
	"go-voy/pkg/cowmap"
	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/policy"
	"go-voy/pkg/policy/redistest"
	"go-voy/pkg/router"
	"go-voy/pkg/secret"
	"go-voy/pkg/stats"
)

func buildPhase1TestEnv(t *testing.T, rs *redistest.Server, teams map[string]*aigw.Team, rlPols map[string]*aigw.RateLimitPolicy, qPols map[string]*aigw.QuotaPolicy, vkRLs []string, rtRLs []string, cache *aigw.ResponseCache) (voyhttp.FilterFactory, string) {
	t.Helper()
	hmacSecret := []byte("0123456789abcdef0123456789abcdef")
	rawToken := "vk_phase1key.secret999"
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
					Timeout: config.Duration(90 * time.Second),
					AI: &config.AIRouteConfig{
						ProviderPool:      "pool/openai",
						RateLimitPolicies: rtRLs,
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
			Teams:      cowmap.FromMap(4, teams),
			TeamMembers: cowmap.FromMap(4, map[string]*aigw.TeamMember{
				"tm/team_a/alice": {
					Name: "tm/team_a/alice", TeamID: "team_a", MemberID: "alice", UserID: "usr_alice_01",
					Role: aigw.RoleMember, Status: aigw.StatusActive,
				},
			}),
			VirtualKeys: cowmap.FromMap(4, map[string]*aigw.VirtualKey{
				"vk_phase1key": {
					Name: "vk/vk_phase1key", KeyID: "vk_phase1key", TeamID: "team_a", MemberID: "alice",
					Status: aigw.StatusActive,
					Verifier: aigw.VirtualKeyVerifier{
						Version: 1, SecretName: "sds/vk-hmac-v1", Digest: digest,
					},
					AllowedModels:     []string{"*"},
					AllowedRoutes:     []string{"*"},
					RateLimitPolicies: vkRLs,
				},
			}),
			Pools: cowmap.FromMap(4, map[string]*aigw.ProviderPool{
				"pool/openai": {
					Name: "pool/openai", Selection: aigw.SelectionWeightedRoundRobin,
					Targets: []aigw.ProviderTarget{{Name: "t1", Cluster: "cl_openai", CredentialSecret: "cred/1", Weight: 1, Enabled: true}},
				},
			}),
			ProviderClusters: cowmap.FromMap(4, map[string]aigw.ProviderClusterInfo{
				"cl_openai": {Cluster: "cl_openai", Provider: "openai", BaseURL: "https://api.openai.com", APIStyle: "API_STYLE_OPENAI_CHAT_COMPLETIONS", SupportsStreaming: true},
			}),
			RateLimits: cowmap.FromMap(4, rlPols),
			Quotas:     cowmap.FromMap(4, qPols),
		},
		Secrets: cowmap.FromMap(4, map[string]*secret.Entry{
			"sds/vk-hmac-v1": {Name: "sds/vk-hmac-v1", Kind: secret.KindGeneric, Generic: hmacSecret},
			"cred/1":         {Name: "cred/1", Kind: secret.KindGeneric, Generic: []byte("sk-test")},
		}),
	})

	polEng, err := policy.NewEngine(&config.RedisConfig{
		Address:          rs.Addr(),
		OperationTimeout: config.Duration(200 * time.Millisecond),
	}, stats.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = polEng.Close() })

	fac := NewFactory(Dependencies{
		NodeID:            "node-1",
		RouteConfigName:   "ai_routes",
		Bundles:           bundles,
		Policy:            polEng,
		Cache:             cache,
		Metrics:           aigw.NewMetrics(stats.NewRegistry()),
		RequireAuth:       true,
		RequireTeamConfig: true,
	})
	return fac, rawToken
}

func runFilterReq(fac voyhttp.FilterFactory, rawToken string, body string) (*voyhttp.StreamContext, voyhttp.StreamFilter) {
	flt := fac()
	hdrs := voyhttp.HeaderMap{}
	hdrs.Set("Authorization", "Bearer "+rawToken)
	hdrs.Set("Content-Type", "application/json")
	ctx := &voyhttp.StreamContext{
		Request: &voyhttp.Request{
			Method:  http.MethodPost,
			Path:    "/v1/chat/completions",
			Headers: hdrs,
			Body:    []byte(body),
		},
		Metadata: map[string]any{},
	}
	if st := flt.DecodeHeaders(ctx, hdrs, false); st == voyhttp.StopIterationHeaders {
		return ctx, flt
	}
	flt.DecodeData(ctx, ctx.Request.Body, true)
	return ctx, flt
}

func TestPhase1FailClosedMissingTeamConfig(t *testing.T) {
	rs := redistest.New(t)
	fac, tok := buildPhase1TestEnv(t, rs, map[string]*aigw.Team{}, nil, nil, nil, nil, nil)
	ctx, flt := runFilterReq(fac, tok, `{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`)
	defer flt.OnDestroy()
	if ctx.Response == nil || ctx.Response.StatusCode != 503 {
		t.Fatalf("expected 503 fail-closed when TeamConfig missing, got %+v", ctx.Response)
	}
	if ctx.Response.Headers.Get("Retry-After") != "" {
		t.Fatalf("policy_unavailable must not return Retry-After")
	}
}

func TestPhase1TwoStageCacheHitSkipsStage2AndStage2RollbackContract(t *testing.T) {
	rs := redistest.New(t)
	vkQPM := uint64(60)
	vkBurst := uint64(2)
	rtQPM := uint64(60)
	rtBurst := uint64(1)
	teamConc := uint32(1)

	rlPols := map[string]*aigw.RateLimitPolicy{
		"ratelimit/vk_qpm":    {Name: "ratelimit/vk_qpm", QPM: &vkQPM, Burst: &vkBurst, FailureMode: aigw.FailClosed, Backend: aigw.BackendRedis, EnforcementMode: aigw.EnforcementEnforce},
		"ratelimit/rt_qpm":    {Name: "ratelimit/rt_qpm", QPM: &rtQPM, Burst: &rtBurst, FailureMode: aigw.FailClosed, Backend: aigw.BackendRedis, EnforcementMode: aigw.EnforcementEnforce},
		"ratelimit/team_conc": {Name: "ratelimit/team_conc", Concurrency: &teamConc, FailureMode: aigw.FailClosed, Backend: aigw.BackendRedis, EnforcementMode: aigw.EnforcementEnforce},
	}
	qPols := map[string]*aigw.QuotaPolicy{
		"quota/team_tiny": {
			Name: "quota/team_tiny", Period: aigw.PeriodDaily, Timezone: "UTC",
			Unit: aigw.UnitTokens, HardLimit: 10, MaxReservation: 5,
			FailureMode: aigw.FailClosed, EnforcementMode: aigw.EnforcementEnforce,
		},
	}
	teams := map[string]*aigw.Team{
		"team_a": {
			Name: "team/team_a", TeamID: "team_a", Status: aigw.StatusActive, Priority: aigw.PriorityP1Normal,
			RateLimitPolicies: []string{"ratelimit/team_conc"},
			QuotaPolicies:     []string{"quota/team_tiny"},
		},
	}

	// Pre-populate exact cache for one body so cache HIT skips Stage 2 (quota/conc)!
	embedCalls := 0
	mockEmbedder := embedderFunc(func(ctx context.Context, text string) ([]float32, error) {
		embedCalls++
		return []float32{1, 0, 0}, nil
	})
	cache := aigw.NewResponseCache(aigw.ResponseCacheConfig{
		MaxExactEntries: 10,
		TTL:             time.Minute,
		Embedder:        mockEmbedder,
		VectorStore:     aigw.NewInMemoryVectorStore(16),
	})
	cachedReqBody := `{"model":"gpt-4o","messages":[{"role":"user","content":"cached hello"}]}`
	cache.Store(context.Background(), "team_a", string(codec.ProtocolOpenAIChat), "gpt-4o", []byte(cachedReqBody), []byte(`{"id":"cached"}`), 10)
	embedCalls = 0 // reset after store

	fac, tok := buildPhase1TestEnv(t, rs, teams, rlPols, qPols, []string{"ratelimit/vk_qpm"}, []string{"ratelimit/rt_qpm"}, cache)

	// 1. Cache HIT request: passes Stage 1, returns 200 immediately WITHOUT hitting Stage 2 tiny quota (which would have rejected!).
	ctxHit, fltHit := runFilterReq(fac, tok, cachedReqBody)
	defer fltHit.OnDestroy()
	if ctxHit.Response == nil || ctxHit.Response.StatusCode != 200 {
		t.Fatalf("expected 200 cache hit bypassing Stage 2, got %+v", ctxHit.Response)
	}
	if ctxHit.Response.Headers.Get("X-AIGW-Cache") != "HIT" {
		t.Fatalf("expected X-AIGW-Cache: HIT")
	}
	if rs.ZCard("aigw:conc:{t:team_a}") != 0 {
		t.Fatalf("cache hit must not acquire concurrency lease")
	}

	// 1b. Exhaust Route burst=1 via the previous hit -> next request MUST be rejected at Stage 1 BEFORE calling Embedder!
	ctxS1Rej, fltS1Rej := runFilterReq(fac, tok, `{"model":"gpt-4o","messages":[{"role":"user","content":"novel prompt"}]}`)
	defer fltS1Rej.OnDestroy()
	if ctxS1Rej.Response == nil || ctxS1Rej.Response.StatusCode != 429 {
		t.Fatalf("expected Stage 1 429 on exhausted route bucket, got %+v", ctxS1Rej.Response)
	}
	if embedCalls != 0 {
		t.Fatalf("Stage 1 rejection must protect semantic cache Embedder (embedCalls=%d, want 0)", embedCalls)
	}

	// 2. Cache MISS request with fresh Route burst (use another route key via fresh env without cache):
	rs2 := redistest.New(t)
	fac2, tok2 := buildPhase1TestEnv(t, rs2, teams, rlPols, qPols, []string{"ratelimit/vk_qpm"}, []string{"ratelimit/rt_qpm"}, nil)
	missBody := `{"model":"gpt-4o","messages":[{"role":"user","content":"uncached"}]}`
	ctxMiss, fltMiss := runFilterReq(fac2, tok2, missBody)
	defer fltMiss.OnDestroy()
	if ctxMiss.Response == nil || ctxMiss.Response.StatusCode != 429 {
		t.Fatalf("expected 429 insufficient_quota, got %+v", ctxMiss.Response)
	}
	var errBody struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	_ = json.Unmarshal(ctxMiss.Response.Body, &errBody)
	if errBody.Error.Code != "insufficient_quota" {
		t.Fatalf("error code = %q, want insufficient_quota", errBody.Error.Code)
	}
	if ctxMiss.Response.Headers.Get("Retry-After") != "" {
		t.Fatalf("insufficient_quota MUST NOT return Retry-After")
	}
	if ctxMiss.Response.Headers.Get("X-RateLimit-Remaining-Requests") != "" {
		t.Fatalf("insufficient_quota MUST NOT return misleading VK QPM headers")
	}
	// Team concurrency lease MUST have been rolled back!
	if rs2.ZCard("aigw:conc:{t:team_a}") != 0 {
		t.Fatalf("Stage 2 compensation leaked team concurrency lease")
	}

	// 3. Second cache MISS immediately:
	// - Route bucket (burst=1) WAS rolled back on Stage 2 failure, so Route allows it!
	// - VK bucket (burst=2) was NOT rolled back (now 2/2 used), so this 2nd request still enters Stage 2 and gets 429 insufficient_quota.
	// - 3rd request MUST be stopped at Stage 1 by VK bucket (burst=2 exhausted!) with rate_limit_exceeded + Retry-After!
	ctxMiss2, fltMiss2 := runFilterReq(fac2, tok2, missBody)
	defer fltMiss2.OnDestroy()
	if ctxMiss2.Response == nil || ctxMiss2.Response.StatusCode != 429 {
		t.Fatalf("expected 2nd miss 429, got %+v", ctxMiss2.Response)
	}
	_ = json.Unmarshal(ctxMiss2.Response.Body, &errBody)
	if errBody.Error.Code != "insufficient_quota" {
		t.Fatalf("2nd miss should pass rolled-back Route bucket and hit Stage 2 quota, got %q", errBody.Error.Code)
	}

	ctxMiss3, fltMiss3 := runFilterReq(fac2, tok2, missBody)
	defer fltMiss3.OnDestroy()
	if ctxMiss3.Response == nil || ctxMiss3.Response.StatusCode != 429 {
		t.Fatalf("expected 3rd miss 429 from VK Stage 1, got %+v", ctxMiss3.Response)
	}
	_ = json.Unmarshal(ctxMiss3.Response.Body, &errBody)
	if errBody.Error.Code != "rate_limit_exceeded" {
		t.Fatalf("3rd miss must be rejected at Stage 1 by non-rolled-back VK bucket, got code=%q", errBody.Error.Code)
	}
	if ctxMiss3.Response.Headers.Get("Retry-After") == "" {
		t.Fatalf("Stage 1 rate_limit_exceeded must include Retry-After")
	}
	if ctxMiss3.Response.Headers.Get("X-RateLimit-Limit-Requests") != "60" {
		t.Fatalf("Stage 1 rate_limit_exceeded must include VK x-ratelimit headers, got %+v", ctxMiss3.Response.Headers)
	}
}

type embedderFunc func(ctx context.Context, text string) ([]float32, error)

func (fn embedderFunc) Embed(ctx context.Context, text string) ([]float32, error) {
	return fn(ctx, text)
}
