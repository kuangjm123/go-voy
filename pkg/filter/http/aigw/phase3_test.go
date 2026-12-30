package aigwfilter

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"

	"go-voy/pkg/aigw"
	"go-voy/pkg/bundle"
	"go-voy/pkg/config"
	"go-voy/pkg/cowmap"
	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/policy"
	"go-voy/pkg/policy/redistest"
	"go-voy/pkg/router"
	"go-voy/pkg/secret"
	"go-voy/pkg/stats"
	"go-voy/pkg/upstream"
)

func TestPhase3NodeOverloadPreStage2LoadSheddingAndPerAttemptFailover(t *testing.T) {
	// 1. Node-local overload guard rejects with 503 + Retry-After before hitting Redis!
	rs := redistest.New(t)
	overload := aigw.NewNodeOverloadGuard(aigw.NodeOverloadConfig{MaxInFlight: 1})
	relHold, ok, _ := overload.TryAdmit()
	if !ok {
		t.Fatal("hold failed")
	}

	supply := aigw.NewSupplyController(aigw.SupplyConfig{
		P2ShedUtilization: 0.50,
	}, nil)

	// Start two upstream mock backends for per-attempt failover testing!
	hits1, hits2 := 0, 0
	up1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits1++
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"u1","model":"gpt-4o","choices":[{"message":{"role":"assistant","content":"from-1"}}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}`))
	}))
	defer up1.Close()
	up2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits2++
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"u2","model":"gpt-4o","choices":[{"message":{"role":"assistant","content":"from-2"}}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}`))
	}))
	defer up2.Close()

	u1, _ := url.Parse(up1.URL)
	u2, _ := url.Parse(up2.URL)
	p1, _ := strconv.Atoi(u1.Port())
	p2, _ := strconv.Atoi(u2.Port())

	reg := stats.NewRegistry()
	cm := upstream.NewManager(reg.Scope("cluster."))
	cl1, _, err := cm.PrepareDynamic(config.Cluster{
		Name: "cl_1", Type: "STATIC", LBPolicy: "ROUND_ROBIN",
		ConnectTimeout: config.Duration(2 * time.Second), MaxConnections: 64,
		LoadAssignment: config.LoadAssignment{ClusterName: "cl_1", Endpoints: []config.LocalityEndpoints{{
			LBEndpoints: []config.LBEndpoint{{Endpoint: config.Endpoint{Address: config.Address{SocketAddress: config.SocketAddress{Address: u1.Hostname(), PortValue: uint32(p1)}}}, Weight: 1}},
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	cl2, _, err := cm.PrepareDynamic(config.Cluster{
		Name: "cl_2", Type: "STATIC", LBPolicy: "ROUND_ROBIN",
		ConnectTimeout: config.Duration(2 * time.Second), MaxConnections: 64,
		LoadAssignment: config.LoadAssignment{ClusterName: "cl_2", Endpoints: []config.LocalityEndpoints{{
			LBEndpoints: []config.LBEndpoint{{Endpoint: config.Endpoint{Address: config.Address{SocketAddress: config.SocketAddress{Address: u2.Hostname(), PortValue: uint32(p2)}}}, Weight: 1}},
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}

	hmacSecret := []byte("0123456789abcdef0123456789abcdef")
	rawToken := "vk_phase3key.secret333"
	mac := hmac.New(sha256.New, hmacSecret)
	mac.Write([]byte(rawToken))
	digest := mac.Sum(nil)

	rtQPM := uint64(60)
	rtBurst := uint64(1)
	teamConc := uint32(10)

	prov, err := router.NewProvider(&config.RouteConfig{
		Name: "ai_routes",
		VirtualHosts: []config.VirtualHost{{
			Name: "default", Domains: []string{"*"},
			Routes: []config.Route{{
				Name: "chat", Match: config.RouteMatch{Prefix: "/v1"},
				Route: config.RouteAction{
					AI: &config.AIRouteConfig{
						ProviderPool:      "pool/p3",
						FallbackPolicy:    "fallback/p3",
						RateLimitPolicies: []string{"ratelimit/rt_qpm"},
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
		Clusters:   cowmap.FromMap(4, map[string]*upstream.Cluster{"cl_1": cl1, "cl_2": cl2}),
		AIGW: &aigw.RuntimeSnapshot{
			Generation: 1,
			Teams: cowmap.FromMap(4, map[string]*aigw.Team{
				"team_p3": {
					Name: "team/team_p3", TeamID: "team_p3", Status: aigw.StatusActive, Priority: aigw.PriorityP2Batch,
					RateLimitPolicies: []string{"ratelimit/team_conc"},
				},
			}),
			TeamMembers: cowmap.FromMap(4, map[string]*aigw.TeamMember{
				"tm/team_p3/bob": {Name: "tm/team_p3/bob", TeamID: "team_p3", MemberID: "bob", Role: aigw.RoleMember, Status: aigw.StatusActive},
			}),
			VirtualKeys: cowmap.FromMap(4, map[string]*aigw.VirtualKey{
				"vk_phase3key": {
					Name: "vk/vk_phase3key", KeyID: "vk_phase3key", TeamID: "team_p3", MemberID: "bob", Status: aigw.StatusActive,
					Verifier:      aigw.VirtualKeyVerifier{Version: 1, SecretName: "sds/hmac", Digest: digest},
					AllowedModels: []string{"*"}, AllowedRoutes: []string{"*"},
				},
			}),
			Pools: cowmap.FromMap(4, map[string]*aigw.ProviderPool{
				"pool/p3": {
					Name: "pool/p3", Selection: aigw.SelectionWeightedRoundRobin,
					Targets: []aigw.ProviderTarget{
						{Name: "t1", Cluster: "cl_1", CredentialSecret: "cred/1", Weight: 1, Enabled: true, Supply: aigw.TargetSupplyLimits{MaxConcurrency: 1}},
						{Name: "t2", Cluster: "cl_2", CredentialSecret: "cred/2", Weight: 1, Enabled: true, Supply: aigw.TargetSupplyLimits{MaxConcurrency: 1}},
					},
				},
			}),
			Fallbacks: cowmap.FromMap(4, map[string]*aigw.FallbackPolicy{
				"fallback/p3": {Name: "fallback/p3", MaxAttempts: 2, Triggers: []aigw.FallbackTrigger{aigw.TriggerRateLimited, aigw.TriggerServerError}},
			}),
			ProviderClusters: cowmap.FromMap(4, map[string]aigw.ProviderClusterInfo{
				"cl_1": {Cluster: "cl_1", Provider: "p1", BaseURL: "https://api.p1.local", APIStyle: "API_STYLE_OPENAI_CHAT_COMPLETIONS", SupportsStreaming: true},
				"cl_2": {Cluster: "cl_2", Provider: "p2", BaseURL: "https://api.p2.local", APIStyle: "API_STYLE_OPENAI_CHAT_COMPLETIONS", SupportsStreaming: true},
			}),
			RateLimits: cowmap.FromMap(4, map[string]*aigw.RateLimitPolicy{
				"ratelimit/rt_qpm":    {Name: "ratelimit/rt_qpm", QPM: &rtQPM, Burst: &rtBurst, FailureMode: aigw.FailClosed, Backend: aigw.BackendRedis},
				"ratelimit/team_conc": {Name: "ratelimit/team_conc", Concurrency: &teamConc, FailureMode: aigw.FailClosed, Backend: aigw.BackendRedis},
			}),
		},
		Secrets: cowmap.FromMap(4, map[string]*secret.Entry{
			"sds/hmac": {Name: "sds/hmac", Kind: secret.KindGeneric, Generic: hmacSecret},
			"cred/1":   {Name: "cred/1", Kind: secret.KindGeneric, Generic: []byte("sk-1")},
			"cred/2":   {Name: "cred/2", Kind: secret.KindGeneric, Generic: []byte("sk-2")},
		}),
	})

	polEng, err := policy.NewEngine(&config.RedisConfig{Address: rs.Addr(), OperationTimeout: config.Duration(200 * time.Millisecond)}, reg)
	if err != nil {
		t.Fatal(err)
	}
	defer polEng.Close()

	aiFac := NewFactory(Dependencies{
		NodeID: "node-1", RouteConfigName: "ai_routes", Bundles: bundles,
		Policy: polEng, Supply: supply, Overload: overload,
		Metrics: aigw.NewMetrics(reg), RequireAuth: true, RequireTeamConfig: true,
	})
	rtFac := router.NewBundleFactory("ai_routes", reg.Scope("router."), 5*time.Second)

	// A. Node Overload rejects immediately with 503 + Retry-After!
	ctxOver, fltOver := runFilterReq(aiFac, rawToken, `{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`)
	fltOver.OnDestroy()
	if ctxOver.Response == nil || ctxOver.Response.StatusCode != 503 || ctxOver.Response.Headers.Get("Retry-After") == "" {
		t.Fatalf("expected 503 + Retry-After from NodeOverloadGuard, got %+v", ctxOver.Response)
	}
	relHold()

	// B. Pre-Stage-2 Priority Load Shedding: saturate t1 (1/2 = 50% >= P2ShedUtilization=0.50).
	//    P2_BATCH request MUST be shed BEFORE Stage 2 Redis (team conc stays 0!), Route GCRA rolled back!
	relT1, ok, _ := supply.AcquireAttempt(aigw.AttemptCandidate{Pool: "pool/p3", Target: "t1", Supply: aigw.TargetSupplyLimits{MaxConcurrency: 1}}, "other", aigw.PriorityP1Normal, 0)
	if !ok {
		t.Fatal("saturate t1 failed")
	}
	ctxShed, fltShed := runFilterReq(aiFac, rawToken, `{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`)
	fltShed.OnDestroy()
	if ctxShed.Response == nil || ctxShed.Response.StatusCode != 503 {
		t.Fatalf("expected 503 from pre-Stage-2 P2 Load Shedding, got %+v", ctxShed.Response)
	}
	if rs.ZCard("aigw:conc:{t:team_p3}") != 0 {
		t.Fatalf("pre-Stage-2 load shedding must NOT hit Stage 2 Redis!")
	}

	// C. Raise P2 threshold so request passes Stage 2, keep t1 saturated -> per-attempt failover skips t1 and succeeds on t2!
	supplyNoShed := aigw.NewSupplyController(aigw.SupplyConfig{P2ShedUtilization: 1.1, P1ShedUtilization: 1.1, SaturationThreshold: 1.1}, nil)
	relT1B, _, _ := supplyNoShed.AcquireAttempt(aigw.AttemptCandidate{Pool: "pool/p3", Target: "t1", Supply: aigw.TargetSupplyLimits{MaxConcurrency: 1}}, "other", aigw.PriorityP1Normal, 0)
	aiFac2 := NewFactory(Dependencies{
		NodeID: "node-1", RouteConfigName: "ai_routes", Bundles: bundles,
		Policy: polEng, Supply: supplyNoShed, Overload: overload,
		Metrics: aigw.NewMetrics(reg), RequireAuth: true, RequireTeamConfig: true,
	})
	hdrs := voyhttp.HeaderMap{}
	hdrs.Set("Authorization", "Bearer "+rawToken)
	hdrs.Set("Content-Type", "application/json")
	runChain := func(aiF, rtF voyhttp.StreamFilter, reqBody string) *voyhttp.StreamContext {
		defer aiF.OnDestroy()
		defer rtF.OnDestroy()
		ctx := &voyhttp.StreamContext{
			Request: &voyhttp.Request{
				Method: http.MethodPost, Path: "/v1/chat/completions", Headers: hdrs,
				Body: []byte(reqBody),
			},
			Metadata: map[string]any{},
		}
		if aiF.DecodeHeaders(ctx, hdrs, false) == voyhttp.StopIterationHeaders {
			return ctx
		}
		if rtF.DecodeHeaders(ctx, hdrs, false) == voyhttp.StopIterationHeaders {
			return ctx
		}
		if aiF.DecodeData(ctx, ctx.Request.Body, true) == voyhttp.StopIterationData {
			return ctx
		}
		rtF.DecodeData(ctx, ctx.Request.Body, true)
		if ctx.Response != nil {
			aiF.EncodeHeaders(ctx, ctx.Response.Headers, true)
		}
		return ctx
	}

	ctxFO := runChain(aiFac2(), rtFac(), `{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`)
	if ctxFO.Response == nil || ctxFO.Response.StatusCode != 200 {
		t.Fatalf("expected 200 via per-attempt failover to t2, got %+v attempts=%+v", ctxFO.Response, ctxFO.Metadata[aigw.RequestContextKey])
	}
	if hits1 != 0 || hits2 != 1 {
		t.Fatalf("expected t1 skipped (hits1=%d) and t2 served (hits2=%d)", hits1, hits2)
	}

	// D. Saturate BOTH t1 and t2 -> all targets supply-limited -> router returns 503 + Retry-After (NEVER 429!), Stage 2 released!
	relT2B, _, _ := supplyNoShed.AcquireAttempt(aigw.AttemptCandidate{Pool: "pool/p3", Target: "t2", Supply: aigw.TargetSupplyLimits{MaxConcurrency: 1}}, "other", aigw.PriorityP1Normal, 0)
	// Use a fresh route burst via new redistest for clean Stage 1 pass
	rsClean := redistest.New(t)
	polEng2, _ := policy.NewEngine(&config.RedisConfig{Address: rsClean.Addr(), OperationTimeout: config.Duration(200 * time.Millisecond)}, reg)
	defer polEng2.Close()
	aiFac3 := NewFactory(Dependencies{
		NodeID: "node-1", RouteConfigName: "ai_routes", Bundles: bundles,
		Policy: polEng2, Supply: supplyNoShed, Overload: overload,
		Metrics: aigw.NewMetrics(reg), RequireAuth: true, RequireTeamConfig: true,
	})
	ctxExh := runChain(aiFac3(), rtFac(), `{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`)
	if ctxExh.Response == nil || ctxExh.Response.StatusCode != 503 || ctxExh.Response.Headers.Get("Retry-After") == "" {
		t.Fatalf("expected 503 + Retry-After when all targets supply-exhausted, got %+v", ctxExh.Response)
	}
	var errObj struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	_ = json.Unmarshal(ctxExh.Response.Body, &errObj)
	if errObj.Error.Code != "service_overloaded" {
		t.Fatalf("expected code=service_overloaded, got %q", errObj.Error.Code)
	}
	if rsClean.ZCard("aigw:conc:{t:team_p3}") != 0 {
		t.Fatalf("expected Stage 2 concurrency released on 503 exhaustion")
	}

	relT1(200, 0, time.Millisecond, nil)
	relT1B(200, 0, time.Millisecond, nil)
	relT2B(200, 0, time.Millisecond, nil)
}
