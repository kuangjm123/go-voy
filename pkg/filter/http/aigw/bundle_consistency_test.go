package aigwfilter_test

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/aigw"
	"go-voy/pkg/bundle"
	aigwfilter "go-voy/pkg/filter/http/aigw"
	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/router"
	"go-voy/pkg/secret"
	"go-voy/pkg/stats"
	"go-voy/pkg/upstream"
	"go-voy/pkg/xds"
	"go-voy/pkg/xds/ads"
	xdsstore "go-voy/pkg/xds/store"
)

func hostPortOf(t *testing.T, rawAddr string) (string, uint32) {
	t.Helper()
	h, pStr, err := net.SplitHostPort(rawAddr)
	if err != nil {
		t.Fatalf("SplitHostPort(%q): %v", rawAddr, err)
	}
	p, err := strconv.Atoi(pStr)
	if err != nil {
		t.Fatalf("Atoi(%q): %v", pStr, err)
	}
	return h, uint32(p)
}

func TestPerRequestBundleConsistencyAcrossMidFlightDeltaAndRelease(t *testing.T) {
	var upstreamAGotAuth, upstreamBGotAuth string
	srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamAGotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"cmpl-a","choices":[{"message":{"role":"assistant","content":"from-a"}}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`))
	}))
	defer srvA.Close()

	srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamBGotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"cmpl-b","choices":[{"message":{"role":"assistant","content":"from-b"}}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`))
	}))
	defer srvB.Close()

	hostA, portA := hostPortOf(t, srvA.Listener.Addr().String())
	hostB, portB := hostPortOf(t, srvB.Listener.Addr().String())

	reg := stats.NewRegistry()
	cm := upstream.NewManager(reg.Scope(""))
	cm.SetRetireTiming(50*time.Millisecond, 500*time.Millisecond)
	defer cm.Close()
	secStore := secret.NewStore()
	bundles := bundle.NewStore()

	st := xdsstore.New(xdsstore.Options{
		Clusters: cm,
		Secrets:  secStore,
		Bundles:  bundles,
	})

	// Frame 1: install cluster-a, cred-a, pool/a, route -> pool/a.
	diags1 := st.ApplyDelta("v1", []ads.DeltaResource{
		{
			Name:    xds.SecretKey("cred-a"),
			Version: "s1",
			Resource: &aigwv1.Resource{
				Key: xds.SecretKey("cred-a"),
				Kind: &aigwv1.Resource_Secret{Secret: &aigwv1.SecretResource{
					Name:          "cred-a",
					Kind:          aigwv1.SecretResource_KIND_GENERIC,
					GenericSecret: []byte("sk-key-a"),
				}},
			},
		},
		{
			Name:    xds.ClusterKey("cluster-a"),
			Version: "c1",
			Resource: &aigwv1.Resource{
				Key: xds.ClusterKey("cluster-a"),
				Kind: &aigwv1.Resource_Cluster{Cluster: &aigwv1.ClusterResource{
					Name:           "cluster-a",
					DiscoveryType:  "STATIC",
					ConnectTimeout: durationpb.New(time.Second),
					StaticEndpoints: []*aigwv1.SocketEndpoint{{
						Address: hostA,
						Port:    portA,
						Weight:  1,
						Enabled: true,
					}},
					Provider: &aigwv1.ProviderClusterConfig{
						Provider:          "openai",
						BaseUrl:           "https://api.openai.com",
						ApiStyle:          aigwv1.ApiStyle_API_STYLE_OPENAI_CHAT_COMPLETIONS,
						SupportsStreaming: true,
					},
				}},
			},
		},
		{
			Name:    "pool/a",
			Version: "p1",
			Resource: &aigwv1.Resource{
				Key: "pool/a",
				Kind: &aigwv1.Resource_ProviderPool{ProviderPool: &aigwv1.ProviderPool{
					Name:      "pool/a",
					Selection: aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN,
					Targets: []*aigwv1.ProviderTarget{{
						Name:             "t-a",
						Cluster:          "cluster-a",
						CredentialSecret: "cred-a",
						Weight:           1,
						Enabled:          true,
						Models:           []*aigwv1.ModelMapping{{RequestedModel: "gpt-4o", UpstreamModel: "gpt-4o"}},
					}},
				}},
			},
		},
		{
			Name:    xds.RouteKey("main", "default", "chat"),
			Version: "r1",
			Resource: &aigwv1.Resource{
				Key: xds.RouteKey("main", "default", "chat"),
				Kind: &aigwv1.Resource_Route{Route: &aigwv1.RouteResource{
					Name:            "chat",
					RouteConfigName: "main",
					VhostName:       "default",
					Domains:         []string{"*"},
					Match:           &aigwv1.RouteMatch{Prefix: "/v1/chat/completions"},
					Ai: &aigwv1.AiRouteConfig{
						ProviderPool:   "pool/a",
						AllowStreaming: true,
					},
				}},
			},
		},
	}, nil)
	if len(diags1) != 0 {
		t.Fatalf("frame 1 diags: %+v", diags1)
	}

	aigwFac := aigwfilter.NewFactory(aigwfilter.Dependencies{
		NodeID:          "node-1",
		RouteConfigName: "main",
		Bundles:         bundles,
		Metrics:         aigw.NewMetrics(reg),
	})
	routerFac := router.NewBundleFactory("main", reg.Scope("http.router."), 5*time.Second)

	// --- Request 1 enters at Generation 1 ---
	af1 := aigwFac()
	rf1 := routerFac()
	defer af1.OnDestroy()
	defer rf1.OnDestroy()

	reqBody := []byte(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`)
	hdrs1 := voyhttp.HeaderMap{}
	hdrs1.Set("Content-Type", "application/json")
	ctx1 := &voyhttp.StreamContext{
		Request: &voyhttp.Request{
			Method:  http.MethodPost,
			Path:    "/v1/chat/completions",
			Host:    "gw.local",
			Headers: hdrs1,
			Body:    reqBody,
		},
		ConfigSnapshot: bundles.Load(),
		Metadata:       make(voyhttp.Metadata),
	}

	if s := af1.DecodeHeaders(ctx1, hdrs1, false); s != voyhttp.ContinueHeaders {
		t.Fatalf("req1 aigw DecodeHeaders failed: st=%v resp=%+v", s, ctx1.Response)
	}
	if s := rf1.DecodeHeaders(ctx1, hdrs1, false); s != voyhttp.ContinueHeaders {
		t.Fatalf("req1 router DecodeHeaders failed: st=%v resp=%+v", s, ctx1.Response)
	}

	// --- Mid-flight Delta (Frame 2): switch route to pool/b + cluster-b + cred-b AND delete all Gen-1 resources! ---
	diags2 := st.ApplyDelta("v2", []ads.DeltaResource{
		{
			Name:    xds.SecretKey("cred-b"),
			Version: "s2",
			Resource: &aigwv1.Resource{
				Key: xds.SecretKey("cred-b"),
				Kind: &aigwv1.Resource_Secret{Secret: &aigwv1.SecretResource{
					Name:          "cred-b",
					Kind:          aigwv1.SecretResource_KIND_GENERIC,
					GenericSecret: []byte("sk-key-b"),
				}},
			},
		},
		{
			Name:    xds.ClusterKey("cluster-b"),
			Version: "c2",
			Resource: &aigwv1.Resource{
				Key: xds.ClusterKey("cluster-b"),
				Kind: &aigwv1.Resource_Cluster{Cluster: &aigwv1.ClusterResource{
					Name:           "cluster-b",
					DiscoveryType:  "STATIC",
					ConnectTimeout: durationpb.New(time.Second),
					StaticEndpoints: []*aigwv1.SocketEndpoint{{
						Address: hostB,
						Port:    portB,
						Weight:  1,
						Enabled: true,
					}},
					Provider: &aigwv1.ProviderClusterConfig{
						Provider:          "openai",
						BaseUrl:           "https://api.openai.com",
						ApiStyle:          aigwv1.ApiStyle_API_STYLE_OPENAI_CHAT_COMPLETIONS,
						SupportsStreaming: true,
					},
				}},
			},
		},
		{
			Name:    "pool/b",
			Version: "p2",
			Resource: &aigwv1.Resource{
				Key: "pool/b",
				Kind: &aigwv1.Resource_ProviderPool{ProviderPool: &aigwv1.ProviderPool{
					Name:      "pool/b",
					Selection: aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN,
					Targets: []*aigwv1.ProviderTarget{{
						Name:             "t-b",
						Cluster:          "cluster-b",
						CredentialSecret: "cred-b",
						Weight:           1,
						Enabled:          true,
						Models:           []*aigwv1.ModelMapping{{RequestedModel: "gpt-4o", UpstreamModel: "gpt-4o"}},
					}},
				}},
			},
		},
		{
			Name:    xds.RouteKey("main", "default", "chat"),
			Version: "r2",
			Resource: &aigwv1.Resource{
				Key: xds.RouteKey("main", "default", "chat"),
				Kind: &aigwv1.Resource_Route{Route: &aigwv1.RouteResource{
					Name:            "chat",
					RouteConfigName: "main",
					VhostName:       "default",
					Domains:         []string{"*"},
					Match:           &aigwv1.RouteMatch{Prefix: "/v1/chat/completions"},
					Ai: &aigwv1.AiRouteConfig{
						ProviderPool:   "pool/b",
						AllowStreaming: true,
					},
				}},
			},
		},
	}, []string{
		xds.ClusterKey("cluster-a"),
		xds.SecretKey("cred-a"),
		"pool/a",
	})
	if len(diags2) != 0 {
		t.Fatalf("frame 2 diags: %+v", diags2)
	}

	// --- Resume Request 1 Body & Forward: MUST still consistently use Gen 1 (cluster-a + sk-key-a)! ---
	if s := af1.DecodeData(ctx1, reqBody, true); s != voyhttp.ContinueData {
		t.Fatalf("req1 aigw DecodeData failed after mid-flight delta: st=%v resp=%+v", s, ctx1.Response)
	}
	_ = rf1.DecodeData(ctx1, reqBody, true)

	if ctx1.Response == nil || ctx1.Response.StatusCode != 200 {
		t.Fatalf("expected req1 200 from cluster-a, got resp=%+v", ctx1.Response)
	}
	if upstreamAGotAuth != "Bearer sk-key-a" {
		t.Fatalf("expected req1 to reach cluster-a with Gen-1 credential, got auth=%q", upstreamAGotAuth)
	}
	if ctx1.ConfigSnapshot != nil {
		t.Fatalf("expected req1 ConfigSnapshot to be released before/during upstream I/O")
	}

	// --- Request 2 enters AFTER Frame 2: MUST atomically use Gen 2 (cluster-b + sk-key-b)! ---
	af2 := aigwFac()
	rf2 := routerFac()
	defer af2.OnDestroy()
	defer rf2.OnDestroy()

	hdrs2 := voyhttp.HeaderMap{}
	hdrs2.Set("Content-Type", "application/json")
	ctx2 := &voyhttp.StreamContext{
		Request: &voyhttp.Request{
			Method:  http.MethodPost,
			Path:    "/v1/chat/completions",
			Host:    "gw.local",
			Headers: hdrs2,
			Body:    reqBody,
		},
		ConfigSnapshot: bundles.Load(),
		Metadata:       make(voyhttp.Metadata),
	}
	voyhttp.RunDecode(ctx2, []voyhttp.StreamFilter{af2, rf2})

	if ctx2.Response == nil || ctx2.Response.StatusCode != 200 {
		t.Fatalf("expected req2 200 from cluster-b, got resp=%+v", ctx2.Response)
	}
	if upstreamBGotAuth != "Bearer sk-key-b" {
		t.Fatalf("expected req2 to reach cluster-b with Gen-2 credential, got auth=%q", upstreamBGotAuth)
	}
	if ctx2.ConfigSnapshot != nil {
		t.Fatalf("expected req2 ConfigSnapshot to be released before/during upstream I/O")
	}
}
