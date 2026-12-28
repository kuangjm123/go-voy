package bundle

import (
	"sync"
	"testing"

	"go-voy/pkg/aigw"
	"go-voy/pkg/config"
	"go-voy/pkg/cowmap"
	"go-voy/pkg/router"
	"go-voy/pkg/secret"
)

func TestBundleStoreAtomicPublishAndCoherence(t *testing.T) {
	st := NewStore()
	if b := st.Load(); b == nil || b.Generation != 0 {
		t.Fatalf("expected initial empty bundle gen=0, got %+v", b)
	}

	var wg sync.WaitGroup
	done := make(chan struct{})

	// Concurrent readers verify that Route, AIGW, and Secret always come from
	// the exact same Generation.
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
					b := st.Load()
					if b.Generation == 0 {
						continue
					}
					if b.AIGW == nil || b.AIGW.Generation != b.Generation {
						t.Errorf("AIGW generation mismatch: bundle=%d aigw=%+v", b.Generation, b.AIGW)
						return
					}
					_, secGen, ok := b.GetGeneric("api-key")
					if !ok || secGen != b.Generation {
						t.Errorf("secret generation mismatch: bundle=%d secGen=%d ok=%v", b.Generation, secGen, ok)
						return
					}
					if b.RouteProvider("main") == nil {
						t.Errorf("missing main route provider at gen=%d", b.Generation)
						return
					}
				}
			}
		}()
	}

	prev := st.Load()
	for gen := uint64(1); gen <= 100; gen++ {
		prov, err := router.NewProvider(&config.RouteConfig{
			Name: "main",
			VirtualHosts: []config.VirtualHost{{
				Name:    "default",
				Domains: []string{"*"},
				Routes:  []config.Route{{Name: "r1", Match: config.RouteMatch{Prefix: "/"}, Route: config.RouteAction{Cluster: "c1"}}},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		sec := &secret.Entry{
			Name:       "api-key",
			Kind:       secret.KindGeneric,
			Generation: gen,
			Generic:    []byte("secret"),
		}
		next := &RuntimeBundle{
			Generation: gen,
			Routes:     prev.Routes.Apply(map[string]*router.Provider{"main": prov}, nil),
			AIGW:       (&aigw.StoreTx{}).ApplyTo(prev.AIGW, gen),
			Clusters:   prev.Clusters,
			Secrets:    prev.Secrets.Apply(map[string]*secret.Entry{"api-key": sec}, nil),
		}
		st.Publish(next)
		prev = next
	}
	close(done)
	wg.Wait()
}

func TestBundleImplementsInterfaces(t *testing.T) {
	b := NewEmpty()
	var _ aigw.SecretLookup = b
	var _ router.ConfigSnapshotView = b
	_ = cowmap.New[int](4)
}
