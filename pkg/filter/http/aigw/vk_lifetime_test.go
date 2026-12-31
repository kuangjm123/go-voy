package aigwfilter

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"net/http"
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
)

func TestVirtualKeyLifetimeBudgetCapIsolationTruncateAndTopUp(t *testing.T) {
	rs := redistest.New(t)

	hmacSecret := []byte("0123456789abcdef0123456789abcdef")
	sign := func(raw string) []byte {
		mac := hmac.New(sha256.New, hmacSecret)
		mac.Write([]byte(raw))
		return mac.Sum(nil)
	}
	tok1 := "vk_lifekey1.secret111"
	tok2 := "vk_lifekey2.secret222"

	prov, err := router.NewProvider(&config.RouteConfig{
		Name: "ai_routes",
		VirtualHosts: []config.VirtualHost{{
			Name:    "default",
			Domains: []string{"*"},
			Routes: []config.Route{{
				Name:  "chat",
				Match: config.RouteMatch{Prefix: "/v1"},
				Route: config.RouteAction{
					Timeout: config.Duration(60 * time.Second),
					AI:      &config.AIRouteConfig{ProviderPool: "pool/openai"},
				},
			}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Deterministic pricing: $10/1M input & output => 10 micros/token.
	rp, err := aigw.NewRuntimePricing(&aigw.PricingCatalog{
		Name:                     "pricing/default",
		PricingVersion:           "test-v1",
		BaseCurrency:             "USD",
		UnpricedModelPolicy:      aigw.UnpricedDefaultRate,
		DefaultInputMicrosPer1M:  10_000_000,
		DefaultOutputMicrosPer1M: 10_000_000,
	})
	if err != nil {
		t.Fatal(err)
	}

	bundles := bundle.NewStore()
	publish := func(gen uint64, cap1, cap2 uint64) {
		bundles.Publish(&bundle.RuntimeBundle{
			Generation: gen,
			Routes:     cowmap.FromMap(4, map[string]*router.Provider{"ai_routes": prov}),
			AIGW: &aigw.RuntimeSnapshot{
				Generation:      gen,
				PricingResolver: rp,
				Teams: cowmap.FromMap(4, map[string]*aigw.Team{
					"team_a": {Name: "team/team_a", TeamID: "team_a", Status: aigw.StatusActive},
				}),
				TeamMembers: cowmap.FromMap(4, map[string]*aigw.TeamMember{
					"tm/team_a/alice": {
						Name: "tm/team_a/alice", TeamID: "team_a", MemberID: "alice", UserID: "usr_alice",
						Role: aigw.RoleMember, Status: aigw.StatusActive,
					},
				}),
				VirtualKeys: cowmap.FromMap(4, map[string]*aigw.VirtualKey{
					"vk_lifekey1": {
						Name: "vk/vk_lifekey1", KeyID: "vk_lifekey1", TeamID: "team_a", MemberID: "alice",
						Status:               aigw.StatusActive,
						Verifier:             aigw.VirtualKeyVerifier{Version: 1, SecretName: "sds/vk-hmac-v1", Digest: sign(tok1)},
						AllowedModels:        []string{"*"},
						AllowedRoutes:        []string{"*"},
						LifetimeBudgetMicros: cap1,
					},
					"vk_lifekey2": {
						Name: "vk/vk_lifekey2", KeyID: "vk_lifekey2", TeamID: "team_a", MemberID: "alice",
						Status:               aigw.StatusActive,
						Verifier:             aigw.VirtualKeyVerifier{Version: 1, SecretName: "sds/vk-hmac-v1", Digest: sign(tok2)},
						AllowedModels:        []string{"*"},
						AllowedRoutes:        []string{"*"},
						LifetimeBudgetMicros: cap2,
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
				RateLimits: cowmap.FromMap(4, map[string]*aigw.RateLimitPolicy{}),
				Quotas:     cowmap.FromMap(4, map[string]*aigw.QuotaPolicy{}),
			},
			Secrets: cowmap.FromMap(4, map[string]*secret.Entry{
				"sds/vk-hmac-v1": {Name: "sds/vk-hmac-v1", Kind: secret.KindGeneric, Generic: hmacSecret},
				"cred/1":         {Name: "cred/1", Kind: secret.KindGeneric, Generic: []byte("sk-test")},
			}),
		})
	}

	// vk_lifekey1 has a small $0.01 (10,000 micros) cap; default request estimate (>10,240 micros)
	// must be truncated to remaining 10,000 micros rather than rejected by max_reservation.
	publish(1, 10_000, 20_000)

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
		Metrics:           aigw.NewMetrics(stats.NewRegistry()),
		RequireAuth:       true,
		RequireTeamConfig: true,
	})

	settleReq := func(rawTok string, actualPrompt, actualComp int64) (*voyhttp.StreamContext, *filter) {
		// Unpriced model "custom-unpriced" uses deterministic 10 micros/token default rate.
		sctx, sf := runFilterReq(fac, rawTok, `{"model":"custom-unpriced","messages":[{"role":"user","content":"hello"}]}`)
		fl := sf.(*filter)
		if sctx.Response == nil && fl.aiCtx != nil {
			fl.aiCtx.Attempts = []aigw.AttemptRecord{{Provider: "openai", StatusCode: 200, Billable: true}}
			fl.aiCtx.Usage = aigw.Usage{
				PromptTokens:     actualPrompt,
				CompletionTokens: actualComp,
				TotalTokens:      actualPrompt + actualComp,
				Source:           aigw.TokenUsageUpstream,
			}
			fl.finalize()
		}
		return sctx, fl
	}

	// 1. Key1 request 1: truncated reservation succeeds, settles at 600 tokens = 6,000 micros.
	ctx1, _ := settleReq(tok1, 200, 400)
	if ctx1.Response != nil {
		t.Fatalf("key1 req1 expected allowed, got %d %s", ctx1.Response.StatusCode, string(ctx1.Response.Body))
	}
	// 2. Key1 request 2: remaining 4,000 micros, settles at 400 tokens = 4,000 micros (total 10,000 = exhausted).
	ctx2, _ := settleReq(tok1, 100, 300)
	if ctx2.Response != nil {
		t.Fatalf("key1 req2 expected allowed, got %d %s", ctx2.Response.StatusCode, string(ctx2.Response.Body))
	}
	// 3. Key1 request 3: exhausted -> 429 insufficient_quota with NO Retry-After header.
	ctx3, _ := settleReq(tok1, 10, 10)
	if ctx3.Response == nil || ctx3.Response.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("key1 req3 expected 429, got %+v", ctx3.Response)
	}
	if ctx3.Response.Headers.Get("Retry-After") != "" {
		t.Fatalf("insufficient_quota must not emit Retry-After, got %q", ctx3.Response.Headers.Get("Retry-After"))
	}
	var errBody struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	_ = json.Unmarshal(ctx3.Response.Body, &errBody)
	if errBody.Error.Code != "insufficient_quota" {
		t.Fatalf("expected insufficient_quota, got %q", errBody.Error.Code)
	}

	// 4. Key2 (same member!) MUST remain unaffected and succeed.
	ctxK2, _ := settleReq(tok2, 100, 100)
	if ctxK2.Response != nil {
		t.Fatalf("key2 under same member should be isolated from key1 cap, got %d %s", ctxK2.Response.StatusCode, string(ctxK2.Response.Body))
	}

	// 5. Verify Redis ledger key format uses lifetime period with no date suffix.
	wantKey := policy.QuotaLedgerKey(policy.LayerKey, "vk_lifekey1", aigw.UnitMicros, "USD", aigw.PeriodLifetime, "UTC", "lifetime")
	if got := rs.GetString(wantKey); got != "10000" {
		t.Fatalf("expected Redis lifetime ledger %s = 10000, got %q", wantKey, got)
	}

	// 6. Top-up Key1 budget from 10,000 -> 25,000 micros immediately unblocks Key1 while preserving 10,000 spent.
	publish(2, 25_000, 20_000)
	ctx4, _ := settleReq(tok1, 200, 300) // +5,000 micros -> 15,000 total
	if ctx4.Response != nil {
		t.Fatalf("key1 after top-up expected allowed, got %d %s", ctx4.Response.StatusCode, string(ctx4.Response.Body))
	}
	if got := rs.GetString(wantKey); got != "15000" {
		t.Fatalf("expected Redis lifetime ledger after top-up = 15000, got %q", got)
	}
}
