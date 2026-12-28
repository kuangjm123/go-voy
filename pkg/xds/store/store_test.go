package store_test

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/config"
	"go-voy/pkg/http"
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

	st := xdsstore.New(xdsstore.Options{
		Clusters: cm,
		Secrets:  secStore,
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
	prov := st.Bundles().Load().RouteProvider("main")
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
	matched2 := st.Bundles().Load().RouteProvider("main").Match(&http.Request{Host: "example.com", Path: "/v1/chat/completions"})
	if matched2 == nil || matched2.Cluster != "cluster-b" {
		t.Fatalf("expected route match switched to cluster-b, got %+v", matched2)
	}

	// Verify listener callback fires with sorted listeners.
	var gotListeners []config.Listener
	st2 := xdsstore.New(xdsstore.Options{
		Clusters:    cm,
		Secrets:     secStore,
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

func TestStoreAtomicBundleCrossComponentConsistency(t *testing.T) {
	reg := stats.NewRegistry()
	cm := upstream.NewManager(reg.Scope(""))
	cm.SetRetireTiming(5*time.Millisecond, 50*time.Millisecond)
	defer cm.Close()
	secStore := secret.NewStore()

	st := xdsstore.New(xdsstore.Options{
		Clusters: cm,
		Secrets:  secStore,
	})
	bundles := st.Bundles()

	var wg sync.WaitGroup
	done := make(chan struct{})
	errCh := make(chan string, 16)

	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
					b := bundles.Load()
					if b == nil || b.Generation == 0 {
						continue
					}
					prov := b.RouteProvider("main")
					if prov == nil {
						errCh <- fmt.Sprintf("gen=%d missing main route provider", b.Generation)
						return
					}
					matched := prov.Match(&http.Request{Host: "example.com", Path: "/v1/chat"})
					if matched == nil {
						errCh <- fmt.Sprintf("gen=%d route did not match", b.Generation)
						return
					}
					expectedCluster := matched.Cluster
					if b.Cluster(expectedCluster) == nil {
						errCh <- fmt.Sprintf("gen=%d route points to %q but cluster missing in bundle", b.Generation, expectedCluster)
						return
					}
					credName := "cred-" + expectedCluster
					raw, _, ok := b.GetGeneric(credName)
					if !ok || string(raw) != "sk-"+expectedCluster {
						errCh <- fmt.Sprintf("gen=%d secret %q mismatch: ok=%v val=%q", b.Generation, credName, ok, string(raw))
						return
					}
					if b.AIGW == nil {
						errCh <- fmt.Sprintf("gen=%d missing AIGW snapshot", b.Generation)
						return
					}
					poolName := "pool/" + expectedCluster
					pool, ok := b.AIGW.Pools.Get(poolName)
					if !ok || pool == nil || len(pool.Targets) != 1 || pool.Targets[0].Cluster != expectedCluster {
						errCh <- fmt.Sprintf("gen=%d pool %q inconsistent with route cluster %q", b.Generation, poolName, expectedCluster)
						return
					}
					// Lock-free admin Status() must never deadlock or race.
					_ = st.Status()
				}
			}
		}()
	}

	var prevName string
	for i := 1; i <= 40; i++ {
		name := fmt.Sprintf("cluster-v%d", i)
		var removed []string
		if prevName != "" {
			removed = []string{
				xds.ClusterKey(prevName),
				xds.SecretKey("cred-" + prevName),
				"pool/" + prevName,
			}
		}
		diags := st.ApplyDelta(fmt.Sprintf("v%d", i), []ads.DeltaResource{
			{
				Name:    xds.SecretKey("cred-" + name),
				Version: fmt.Sprintf("s%d", i),
				Resource: &aigwv1.Resource{
					Key: xds.SecretKey("cred-" + name),
					Kind: &aigwv1.Resource_Secret{Secret: &aigwv1.SecretResource{
						Name:          "cred-" + name,
						Kind:          aigwv1.SecretResource_KIND_GENERIC,
						GenericSecret: []byte("sk-" + name),
					}},
				},
			},
			{
				Name:    xds.ClusterKey(name),
				Version: fmt.Sprintf("c%d", i),
				Resource: &aigwv1.Resource{
					Key: xds.ClusterKey(name),
					Kind: &aigwv1.Resource_Cluster{Cluster: &aigwv1.ClusterResource{
						Name:           name,
						DiscoveryType:  "STATIC",
						ConnectTimeout: durationpb.New(time.Second),
						StaticEndpoints: []*aigwv1.SocketEndpoint{{
							Address: "127.0.0.1",
							Port:    uint32(18000 + i),
							Weight:  1,
							Enabled: true,
						}},
					}},
				},
			},
			{
				Name:    "pool/" + name,
				Version: fmt.Sprintf("p%d", i),
				Resource: &aigwv1.Resource{
					Key: "pool/" + name,
					Kind: &aigwv1.Resource_ProviderPool{ProviderPool: &aigwv1.ProviderPool{
						Name:      "pool/" + name,
						Selection: aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN,
						Targets: []*aigwv1.ProviderTarget{{
							Name:             "t1",
							Cluster:          name,
							CredentialSecret: "cred-" + name,
							Weight:           1,
							Enabled:          true,
						}},
					}},
				},
			},
			{
				Name:    xds.RouteKey("main", "default", "r1"),
				Version: fmt.Sprintf("r%d", i),
				Resource: &aigwv1.Resource{
					Key: xds.RouteKey("main", "default", "r1"),
					Kind: &aigwv1.Resource_Route{Route: &aigwv1.RouteResource{
						Name:            "r1",
						RouteConfigName: "main",
						VhostName:       "default",
						Domains:         []string{"*"},
						Match:           &aigwv1.RouteMatch{Prefix: "/v1/chat"},
						Cluster:         name,
					}},
				},
			},
		}, removed)
		if len(diags) != 0 {
			t.Fatalf("frame %d unexpected diags: %+v", i, diags)
		}
		prevName = name
	}

	close(done)
	wg.Wait()
	select {
	case msg := <-errCh:
		t.Fatal(msg)
	default:
	}
}
