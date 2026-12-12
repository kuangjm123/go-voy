// Package istio wires the SotW ADS client and resource coordinator into the
// data plane lifecycle. It holds no AI domain, policy, or billing logic.
package istio

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log"
	"os"
	"sort"
	"strings"
	"sync"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	"go-voy/pkg/config"
	"go-voy/pkg/router"
	"go-voy/pkg/stats"
	"go-voy/pkg/upstream"
	"go-voy/pkg/xds"
	"go-voy/pkg/xds/ads"
	"go-voy/pkg/xds/coordinator"
)

// Options configures the Istio/ADS module.
type Options struct {
	Node         config.Node
	ADS          *config.ADSConfig
	Clusters     *upstream.Manager
	RouteHandles map[string]*router.ProviderHandle
	Registry     *stats.Registry
	DialOptions  []grpc.DialOption
}

// Status is the admin-facing snapshot of ADS subscriptions and coordinator
// warming/generation state.
type Status struct {
	Ready         bool                   `json:"ready"`
	FetchTimedOut bool                   `json:"fetch_timed_out"`
	Subscriptions []ads.SubStateSnapshot `json:"subscriptions"`
	Coordinator   coordinator.Status     `json:"coordinator"`
}

// Module owns the ADS client and coordinator lifecycle.
type Module struct {
	client *ads.Client
	coord  *coordinator.Coordinator

	mu      sync.Mutex
	started bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// New builds the ADS client and coordinator without dialing yet; call Start to
// begin the background ADS stream.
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

	routeNames := make([]string, 0, len(opts.RouteHandles))
	for name := range opts.RouteHandles {
		routeNames = append(routeNames, name)
	}
	sort.Strings(routeNames)

	requiredSet, requiredList, err := resolveRequiredTypes(opts.ADS.RequiredTypes, len(routeNames) > 0)
	if err != nil {
		return nil, err
	}

	subs := []ads.Subscription{
		{TypeURL: xds.ClusterType, Required: requiredSet[xds.ClusterType]},
	}
	if len(routeNames) > 0 {
		subs = append(subs, ads.Subscription{
			TypeURL:  xds.RouteType,
			Names:    routeNames,
			Required: requiredSet[xds.RouteType],
		})
	}

	coord := coordinator.New(opts.Clusters, opts.RouteHandles, nil)
	client, err := ads.New(ads.Config{
		Node: &corev3.Node{
			Id:      opts.Node.ID,
			Cluster: opts.Node.Cluster,
		},
		Address:             opts.ADS.Address,
		Creds:               creds,
		DialOptions:         opts.DialOptions,
		Subs:                subs,
		Applier:             coord,
		Factory:             coordinator.Factory,
		Required:            requiredList,
		InitialFetchTimeout: opts.ADS.InitialFetchTimeout.Std(),
		BackoffBase:         opts.ADS.BackoffBase.Std(),
		BackoffMax:          opts.ADS.BackoffMax.Std(),
	}, opts.Registry)
	if err != nil {
		return nil, err
	}
	coord.SetWarmingObserver(client.SetWarming)

	return &Module{
		client: client,
		coord:  coord,
	}, nil
}

// Start launches the background ADS client loop. Safe to call once.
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
			log.Printf("istio ads stopped: %v", err)
		}
	}()
}

// Close stops the ADS stream and waits for the background loop to exit.
func (m *Module) Close() {
	m.mu.Lock()
	cancel := m.cancel
	m.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	m.wg.Wait()
}

// Ready reports whether all required xDS subscriptions are synced and none are
// warming.
func (m *Module) Ready() bool {
	return m.client.Ready()
}

// Status returns the current ADS subscription and coordinator state.
func (m *Module) Status() Status {
	return Status{
		Ready:         m.client.Ready(),
		FetchTimedOut: m.client.FetchTimedOut(),
		Subscriptions: m.client.StateSnapshot(),
		Coordinator:   m.coord.Status(),
	}
}

// Coordinator exposes the coordinator for inspection and tests.
func (m *Module) Coordinator() *coordinator.Coordinator {
	return m.coord
}

func resolveRequiredTypes(raw []string, hasRDS bool) (map[xds.TypeURL]bool, []xds.TypeURL, error) {
	set := make(map[xds.TypeURL]bool)
	var list []xds.TypeURL
	add := func(t xds.TypeURL) {
		if !set[t] {
			set[t] = true
			list = append(list, t)
		}
	}

	if len(raw) == 0 {
		add(xds.ClusterType)
		if hasRDS {
			add(xds.RouteType)
		}
		return set, list, nil
	}

	for _, entry := range raw {
		switch strings.ToUpper(entry) {
		case "CDS", strings.ToUpper(string(xds.ClusterType)):
			add(xds.ClusterType)
		case "RDS", strings.ToUpper(string(xds.RouteType)):
			if !hasRDS {
				return nil, nil, fmt.Errorf("istio.ads: RDS listed in required_types, but no listener configures rds")
			}
			add(xds.RouteType)
		default:
			return nil, nil, fmt.Errorf("istio.ads: unsupported required_type %q", entry)
		}
	}
	return set, list, nil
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
