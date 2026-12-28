package aigwfilter

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"testing"

	"go-voy/pkg/aigw"
	"go-voy/pkg/bundle"
	"go-voy/pkg/config"
	"go-voy/pkg/cowmap"
	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/router"
	"go-voy/pkg/secret"
	"go-voy/pkg/stats"
)

func TestListModelsEndpointFilteredByVirtualKey(t *testing.T) {
	hmacSecret := []byte("0123456789abcdef0123456789abcdef")
	rawToken := "vk_test123.secret12345"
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
							{Model: "deepseek-chat", ProviderPool: "pool/deepseek"},
							{Model: "gpt-4o", ProviderPool: "pool/openai"},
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
				"vk_test123": {
					KeyID:    "vk_test123",
					TeamID:   "team_a",
					MemberID: "alice",
					Status:   aigw.StatusActive,
					Verifier: aigw.VirtualKeyVerifier{
						Version:    1,
						SecretName: "sds/vk-hmac-v1",
						Digest:     digest,
					},
					AllowedModels: []string{"deepseek-chat"},
					AllowedRoutes: []string{"*"},
				},
			}),
			Pools: cowmap.FromMap(4, map[string]*aigw.ProviderPool{
				"pool/deepseek": {Name: "pool/deepseek"},
				"pool/openai":   {Name: "pool/openai"},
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
	flt := fac()
	defer flt.OnDestroy()

	hdrs := voyhttp.HeaderMap{}
	hdrs.Set("Authorization", "Bearer "+rawToken)
	ctx := &voyhttp.StreamContext{
		Request: &voyhttp.Request{
			Method:  http.MethodGet,
			Path:    "/v1/models",
			Headers: hdrs,
		},
	}

	st := flt.DecodeHeaders(ctx, hdrs, true)
	if st != voyhttp.StopIterationHeaders || ctx.Response == nil || ctx.Response.StatusCode != 200 {
		t.Fatalf("expected 200 StopIterationHeaders, got st=%v resp=%+v", st, ctx.Response)
	}

	var body struct {
		Object string `json:"object"`
		Data   []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(ctx.Response.Body, &body); err != nil {
		t.Fatal(err)
	}
	if body.Object != "list" || len(body.Data) != 1 || body.Data[0].ID != "deepseek-chat" {
		t.Fatalf("unexpected /v1/models response: %+v", body)
	}
}
