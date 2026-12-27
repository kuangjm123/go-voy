// Package istio wires the pure Delta ADS client and incremental RWMutex Store
// into the data plane lifecycle. It holds no AI domain, policy, or billing logic.
package istio

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log"
	"os"
	"sync"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	"go-voy/pkg/aigw"
	"go-voy/pkg/config"
	"go-voy/pkg/router"
	"go-voy/pkg/secret"
	"go-voy/pkg/stats"
	"go-voy/pkg/upstream"
	"go-voy/pkg/xds/ads"
	xdsstore "go-voy/pkg/xds/store"
)

// Options configures the Delta ADS module.
type Options struct {
	Node              config.Node
	ADS               *config.ADSConfig
	Clusters          *upstream.Manager
	RouteHandles      map[string]*router.ProviderHandle
	Secrets           *secret.Store
	AIGW              *aigw.SnapshotStore
	Security          *aigw.SecurityPolicy
	OnListeners       func([]config.Listener) error
	EnableLDS         bool
	EnableM3Resources bool
	Registry          *stats.Registry
	DialOptions       []grpc.DialOption
}

// Status is the admin-facing snapshot of Delta ADS subscription and Store state.
type Status struct {
	Ready         bool                   `json:"ready"`
	FetchTimedOut bool                   `json:"fetch_timed_out"`
	Subscriptions []ads.SubStateSnapshot `json:"subscriptions"`
	Store         xdsstore.Status        `json:"store"`
}

// Module owns the Delta ADS client and incremental Store lifecycle.
type Module struct {
	client *ads.Client
	store  *xdsstore.Store

	mu      sync.Mutex
	started bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// New builds the Delta ADS client and Store without dialing yet; call Start to
// begin the background Delta ADS stream.
func New(opts Options) (*Module, error) {
	if opts.ADS == nil {
		return nil, fmt.Errorf("istio: ads config is required")
	}
	if opts.Clusters == nil {
		return nil, fmt.Errorf("istio: cluster manager is required")
	}

	creds, err := loadTransportCreds(opts.ADS)
	if err != nil {
		return nil, err
	}

	st := xdsstore.New(xdsstore.Options{
		Clusters:     opts.Clusters,
		RouteHandles: opts.RouteHandles,
		Secrets:      opts.Secrets,
		AIGW:         opts.AIGW,
		Security:     opts.Security,
		OnListeners:  opts.OnListeners,
	})

	client, err := ads.New(ads.Config{
		Node: &corev3.Node{
			Id:      opts.Node.ID,
			Cluster: opts.Node.Cluster,
		},
		Address:             opts.ADS.Address,
		Creds:               creds,
		DialOptions:         opts.DialOptions,
		Applier:             st,
		InitialFetchTimeout: opts.ADS.InitialFetchTimeout.Std(),
		BackoffBase:         opts.ADS.BackoffBase.Std(),
		BackoffMax:          opts.ADS.BackoffMax.Std(),
	}, opts.Registry)
	if err != nil {
		return nil, err
	}

	return &Module{
		client: client,
		store:  st,
	}, nil
}

// Start launches the background Delta ADS client loop. Safe to call once.
func (m *Module) Start() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.started {
		return
	}
	m.started = true
	ctx, cancel := context.WithCancel(context.Background())
	m.cancel = cancel
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		if err := m.client.Run(ctx); err != nil && ctx.Err() == nil {
			log.Printf("istio delta ads stopped: %v", err)
		}
	}()
}

// Close stops the Delta ADS stream and waits for the background loop to exit.
func (m *Module) Close() {
	m.mu.Lock()
	cancel := m.cancel
	m.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	m.wg.Wait()
}

// Ready reports whether the initial Delta Resource frame has been applied.
func (m *Module) Ready() bool {
	return m.client.Ready()
}

// Status returns the current Delta ADS subscription and Store state.
func (m *Module) Status() Status {
	return Status{
		Ready:         m.client.Ready(),
		FetchTimedOut: m.client.FetchTimedOut(),
		Subscriptions: m.client.StateSnapshot(),
		Store:         m.store.Status(),
	}
}

// Store exposes the incremental xDS Store for listener handle wiring and tests.
func (m *Module) Store() *xdsstore.Store {
	return m.store
}

// Client exposes the underlying Delta ADS client for inspection and tests.
func (m *Module) Client() *ads.Client {
	return m.client
}

func loadTransportCreds(cfg *config.ADSConfig) (credentials.TransportCredentials, error) {
	if cfg.TLS == nil {
		if !cfg.Insecure {
			return nil, fmt.Errorf("istio.ads: either tls or insecure: true is required")
		}
		return insecure.NewCredentials(), nil
	}

	caBytes, err := os.ReadFile(cfg.TLS.CAFile)
	if err != nil {
		return nil, fmt.Errorf("istio.ads.tls: read ca_file %q: %w", cfg.TLS.CAFile, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caBytes) {
		return nil, fmt.Errorf("istio.ads.tls: invalid PEM in ca_file %q", cfg.TLS.CAFile)
	}

	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    pool,
		ServerName: cfg.ServerName,
	}
	if cfg.TLS.CertFile != "" || cfg.TLS.KeyFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.TLS.CertFile, cfg.TLS.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("istio.ads.tls: load client keypair: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	return credentials.NewTLS(tlsCfg), nil
}
