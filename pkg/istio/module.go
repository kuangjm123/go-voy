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

	"go-voy/pkg/aigw"
	"go-voy/pkg/config"
	"go-voy/pkg/router"
	"go-voy/pkg/secret"
	"go-voy/pkg/stats"
	"go-voy/pkg/upstream"
	"go-voy/pkg/xds"
	"go-voy/pkg/xds/ads"
	"go-voy/pkg/xds/coordinator"
)

// Options configures the Istio/ADS module.
type Options struct {
	Node              config.Node
	ADS               *config.ADSConfig
	Clusters          *upstream.Manager
	RouteHandles      map[string]*router.ProviderHandle
	Secrets           *secret.Store
	AIGW              *aigw.SnapshotStore
	Security          *aigw.SecurityPolicy
	ListenerSecrets   []coordinator.ListenerSecretRef
	OnListeners       func([]config.Listener) error
	EnableLDS         bool
	EnableM3Resources bool
	Registry          *stats.Registry
	DialOptions       []grpc.DialOption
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

	enableLDS := opts.EnableLDS
	if !enableLDS {
		for _, r := range opts.ADS.RequiredTypes {
			if strings.EqualFold(r, "LDS") || strings.EqualFold(r, string(xds.ListenerType)) {
				enableLDS = true
				break
			}
		}
	}
	requiredSet, requiredList, err := resolveRequiredTypes(opts.ADS.RequiredTypes, len(routeNames) > 0, enableLDS)
	if err != nil {
		return nil, err
	}

	subs := []ads.Subscription{
		{TypeURL: xds.ClusterType, Required: requiredSet[xds.ClusterType]},
		{
			TypeURL:  xds.EndpointType,
			Names:    []string{"__none__"}, // replaced dynamically via SetResourceNames as EDS clusters arrive
			Required: requiredSet[xds.EndpointType],
		},
	}
	if enableLDS {
		subs = append(subs, ads.Subscription{
			TypeURL:  xds.ListenerType,
			Required: requiredSet[xds.ListenerType],
		})
	}
	if len(routeNames) > 0 {
		subs = append(subs, ads.Subscription{
			TypeURL:  xds.RouteType,
			Names:    routeNames,
			Required: requiredSet[xds.RouteType],
		})
	} else if enableLDS {
		subs = append(subs, ads.Subscription{
			TypeURL:  xds.RouteType,
			Names:    []string{"__none__"}, // replaced dynamically via SetRouteNamesObserver as LDS listeners arrive
			Required: requiredSet[xds.RouteType],
		})
	}
	initSecretSet := make(map[string]struct{})
	for _, ref := range opts.ListenerSecrets {
		if ref.ServerCertSecret != "" {
			initSecretSet[ref.ServerCertSecret] = struct{}{}
		}
		if ref.ValidationContextSecret != "" {
			initSecretSet[ref.ValidationContextSecret] = struct{}{}
		}
	}
	initSecretNames := make([]string, 0, len(initSecretSet))
	for name := range initSecretSet {
		initSecretNames = append(initSecretNames, name)
	}
	sort.Strings(initSecretNames)
	if len(initSecretNames) == 0 {
		initSecretNames = []string{"__none__"}
	}
	if opts.Secrets != nil || requiredSet[xds.SecretType] || len(opts.ListenerSecrets) > 0 {
		subs = append(subs, ads.Subscription{
			TypeURL:  xds.SecretType,
			Names:    initSecretNames,
			Required: requiredSet[xds.SecretType],
		})
	}
	if opts.AIGW != nil || requiredSet[xds.ProviderPoolType] {
		subs = append(subs, ads.Subscription{
			TypeURL:  xds.ProviderPoolType,
			Required: requiredSet[xds.ProviderPoolType],
		})
	}
	if opts.AIGW != nil || requiredSet[xds.FallbackPolicyType] {
		subs = append(subs, ads.Subscription{
			TypeURL:  xds.FallbackPolicyType,
			Required: requiredSet[xds.FallbackPolicyType],
		})
	}
	if opts.AIGW != nil || requiredSet[xds.RouteGroupType] {
		subs = append(subs, ads.Subscription{
			TypeURL:  xds.RouteGroupType,
			Required: requiredSet[xds.RouteGroupType],
		})
	}
	if opts.EnableM3Resources || requiredSet[xds.TeamMemberType] {
		subs = append(subs, ads.Subscription{
			TypeURL:  xds.TeamMemberType,
			Required: requiredSet[xds.TeamMemberType],
		})
	}
	if opts.EnableM3Resources || requiredSet[xds.VirtualKeyType] {
		subs = append(subs, ads.Subscription{
			TypeURL:  xds.VirtualKeyType,
			Required: requiredSet[xds.VirtualKeyType],
		})
	}
	if opts.EnableM3Resources || requiredSet[xds.RateLimitPolicyType] {
		subs = append(subs, ads.Subscription{
			TypeURL:  xds.RateLimitPolicyType,
			Required: requiredSet[xds.RateLimitPolicyType],
		})
	}
	if opts.EnableM3Resources || requiredSet[xds.QuotaPolicyType] {
		subs = append(subs, ads.Subscription{
			TypeURL:  xds.QuotaPolicyType,
			Required: requiredSet[xds.QuotaPolicyType],
		})
	}

	coord := coordinator.NewWithOptions(coordinator.Options{
		Clusters:        opts.Clusters,
		RouteHandles:    opts.RouteHandles,
		Secrets:         opts.Secrets,
		AIGW:            opts.AIGW,
		Security:        opts.Security,
		ListenerSecrets: opts.ListenerSecrets,
		OnListeners:     opts.OnListeners,
	})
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
	coord.SetEndpointNamesObserver(func(names []string) error {
		if len(names) == 0 {
			return client.SetResourceNames(xds.EndpointType, []string{"__none__"})
		}
		return client.SetResourceNames(xds.EndpointType, names)
	})
	if enableLDS {
		coord.SetRouteNamesObserver(func(names []string) error {
			if len(names) == 0 {
				return client.SetResourceNames(xds.RouteType, []string{"__none__"})
			}
			return client.SetResourceNames(xds.RouteType, names)
		})
	}
	if opts.Secrets != nil || requiredSet[xds.SecretType] || len(opts.ListenerSecrets) > 0 || enableLDS {
		coord.SetSecretNamesObserver(func(names []string) error {
			if len(names) == 0 {
				return client.SetResourceNames(xds.SecretType, []string{"__none__"})
			}
			return client.SetResourceNames(xds.SecretType, names)
		})
	}
	if len(opts.ListenerSecrets) > 0 {
		coord.SyncListenerSecrets()
	}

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

func resolveRequiredTypes(raw []string, hasRDS, enableLDS bool) (map[xds.TypeURL]bool, []xds.TypeURL, error) {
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
		if enableLDS && !hasRDS {
			add(xds.ListenerType)
		}
		return set, list, nil
	}

	for _, entry := range raw {
		switch strings.ToUpper(entry) {
		case "LDS", strings.ToUpper(string(xds.ListenerType)):
			add(xds.ListenerType)
		case "CDS", strings.ToUpper(string(xds.ClusterType)):
			add(xds.ClusterType)
		case "RDS", strings.ToUpper(string(xds.RouteType)):
			if !hasRDS && !enableLDS {
				return nil, nil, fmt.Errorf("istio.ads: RDS listed in required_types, but no listener configures rds")
			}
			add(xds.RouteType)
		case "EDS", strings.ToUpper(string(xds.EndpointType)):
			add(xds.EndpointType)
		case "SDS", strings.ToUpper(string(xds.SecretType)):
			add(xds.SecretType)
		case "PROVIDER_POOL", strings.ToUpper(string(xds.ProviderPoolType)):
			add(xds.ProviderPoolType)
		case "FALLBACK", strings.ToUpper(string(xds.FallbackPolicyType)):
			add(xds.FallbackPolicyType)
		case "TEAM_MEMBER", strings.ToUpper(string(xds.TeamMemberType)):
			add(xds.TeamMemberType)
		case "VIRTUAL_KEY", strings.ToUpper(string(xds.VirtualKeyType)):
			add(xds.VirtualKeyType)
		case "RATE_LIMIT", strings.ToUpper(string(xds.RateLimitPolicyType)):
			add(xds.RateLimitPolicyType)
		case "QUOTA", strings.ToUpper(string(xds.QuotaPolicyType)):
			add(xds.QuotaPolicyType)
		case "ROUTEGROUP", "ROUTE_GROUP", strings.ToUpper(string(xds.RouteGroupType)):
			add(xds.RouteGroupType)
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
