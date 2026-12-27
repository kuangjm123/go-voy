package store_test

import (
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/aigw"
	"go-voy/pkg/config"
	"go-voy/pkg/http"
	"go-voy/pkg/router"
	"go-voy/pkg/secret"
	"go-voy/pkg/stats"
	"go-voy/pkg/upstream"
	"go-voy/pkg/xds"
	"go-voy/pkg/xds/ads"
	xdsstore "go-voy/pkg/xds/store"
)

func TestStoreIncrementalUpdatesTwoPhaseDeleteAndErrorIsolation(t *testing.T) {
	reg := stats.NewRegistry()
	cm := upstream.NewManager(reg.Scope(""))
	defer cm.Close()
	secStore := secret.NewStore()
	aigwStore := aigw.NewSnapshotStore()
	routeHandle := router.NewProviderHandle(nil)

	st := xdsstore.New(xdsstore.Options{
		Clusters:     cm,
		RouteHandles: map[string]*router.ProviderHandle{"main": routeHandle},
		Secrets:      secStore,
		AIGW:         aigwStore,
	})

	// Frame 1: Add Secret + Cluster A + ProviderPool + Route r1 + 1 invalid Route (bad regex).
	diags := st.ApplyDelta("v1", []ads.DeltaResource{
		{
			Name:    xds.SecretKey("openai-key"),
			Version: "s1",
			Resource: &aigwv1.Resource{
				Key: xds.SecretKey("openai-key"),
				Kind: &aigwv1.Resource_Secret{Secret: &aigwv1.SecretResource{
					Name:          "openai-key",
					Kind:          aigwv1.SecretResource_KIND_GENERIC,
					GenericSecret: []byte("sk-test-123"),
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
						Address: "127.0.0.1",
						Port:    18080,
						Weight:  1,
						Enabled: true,
					}},
				}},
			},
		},
		{
			Name:    xds.RouteKey("main", "default", "r1"),
			Version: "r1",
			Resource: &aigwv1.Resource{
				Key: xds.RouteKey("main", "default", "r1"),
				Kind: &aigwv1.Resource_Route{Route: &aigwv1.RouteResource{
					Name:            "r1",
					RouteConfigName: "main",
					VhostName:       "default",
					Domains:         []string{"*"},
					Order:           0,
					Match:           &aigwv1.RouteMatch{Prefix: "/v1/chat"},
					Cluster:         "cluster-a",
				}},
			},
		},
		{
			Name:    xds.RouteKey("main", "default", "bad-regex"),
			Version: "rbad",
			Resource: &aigwv1.Resource{
				Key: xds.RouteKey("main", "default", "bad-regex"),
				Kind: &aigwv1.Resource_Route{Route: &aigwv1.RouteResource{
					Name:            "bad-regex",
					RouteConfigName: "main",
					VhostName:       "default",
					Domains:         []string{"*"},
					Order:           1,
					Match:           &aigwv1.RouteMatch{Regex: "[unclosed"},
					Cluster:         "cluster-a",
				}},
			},
		},
	}, nil)

	// Invalid regex route must be isolated and reported, while valid resources apply!
	if len(diags) != 1 || diags[0].Key != xds.RouteKey("main", "default", "bad-regex") || diags[0].Error == "" {
		t.Fatalf("expected 1 isolated error diagnostic for bad-regex, got %+v", diags)
	}
	if cm.Get("cluster-a") == nil {
		t.Fatal("expected cluster-a to be installed")
	}
	if !secStore.Has("openai-key", secret.KindGeneric) {
		t.Fatal("expected openai-key secret to be installed")
	}
	prov := routeHandle.Get()
	if prov == nil {
		t.Fatal("expected route provider to be compiled")
	}
	matched := prov.Match(&http.Request{Host: "example.com", Path: "/v1/chat/completions"})
	if matched == nil || matched.Cluster != "cluster-a" {
		t.Fatalf("expected route match to cluster-a, got %+v", matched)
	}

	// Frame 2 (Same-Frame Replacement): Add cluster-b, switch r1 -> cluster-b, remove cluster-a.
	diags2 := st.ApplyDelta("v2", []ads.DeltaResource{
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
						Address: "127.0.0.1",
						Port:    18081,
						Weight:  1,
						Enabled: true,
					}},
				}},
			},
		},
		{
			Name:    xds.RouteKey("main", "default", "r1"),
			Version: "r2",
			Resource: &aigwv1.Resource{
				Key: xds.RouteKey("main", "default", "r1"),
				Kind: &aigwv1.Resource_Route{Route: &aigwv1.RouteResource{
					Name:            "r1",
					RouteConfigName: "main",
					VhostName:       "default",
					Domains:         []string{"*"},
					Order:           0,
					Match:           &aigwv1.RouteMatch{Prefix: "/v1/chat"},
					Cluster:         "cluster-b",
				}},
			},
		},
	}, []string{xds.ClusterKey("cluster-a")})

	if len(diags2) != 0 {
		t.Fatalf("unexpected diagnostics on frame 2: %+v", diags2)
	}
	if cm.Get("cluster-b") == nil || cm.Get("cluster-a") != nil {
		t.Fatalf("expected cluster-b active and cluster-a retired")
	}
	matched2 := routeHandle.Get().Match(&http.Request{Host: "example.com", Path: "/v1/chat/completions"})
	if matched2 == nil || matched2.Cluster != "cluster-b" {
		t.Fatalf("expected route match switched to cluster-b, got %+v", matched2)
	}

	// Verify listener callback fires with sorted listeners.
	var gotListeners []config.Listener
	st2 := xdsstore.New(xdsstore.Options{
		Clusters:    cm,
		Secrets:     secStore,
		AIGW:        aigwStore,
		OnListeners: func(ls []config.Listener) error { gotListeners = ls; return nil },
	})
	diags3 := st2.ApplyDelta("v3", []ads.DeltaResource{
		{
			Name:    xds.ListenerKey("http-in"),
			Version: "l1",
			Resource: &aigwv1.Resource{
				Key: xds.ListenerKey("http-in"),
				Kind: &aigwv1.Resource_Listener{Listener: &aigwv1.ListenerResource{
					Name:            "http-in",
					Address:         "127.0.0.1",
					Port:            18088,
					Protocol:        "HTTP",
					RouteConfigName: "main",
				}},
			},
		},
	}, nil)
	if len(diags3) != 0 || len(gotListeners) != 1 || gotListeners[0].Name != "http-in" {
		t.Fatalf("expected listener http-in applied cleanly, diags=%+v listeners=%+v", diags3, gotListeners)
	}
}
