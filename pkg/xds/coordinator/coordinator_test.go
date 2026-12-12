package coordinator

import (
	"testing"

	clusterv3 "github.com/envoyproxy/go-control-plane/envoy/config/cluster/v3"
	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	endpointv3 "github.com/envoyproxy/go-control-plane/envoy/config/endpoint/v3"
	routev3 "github.com/envoyproxy/go-control-plane/envoy/config/route/v3"
	tlsv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/transport_sockets/tls/v3"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/structpb"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/aigw"
	"go-voy/pkg/config"
	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/router"
	"go-voy/pkg/secret"
	"go-voy/pkg/stats"
	"go-voy/pkg/upstream"
	"go-voy/pkg/xds"
	"go-voy/pkg/xds/ads"
)

func pbCluster(name, ip string, port uint32) *clusterv3.Cluster {
	return &clusterv3.Cluster{
		Name: name,
		LoadAssignment: &endpointv3.ClusterLoadAssignment{
			ClusterName: name,
			Endpoints: []*endpointv3.LocalityLbEndpoints{{
				LbEndpoints: []*endpointv3.LbEndpoint{{
					HostIdentifier: &endpointv3.LbEndpoint_Endpoint{
						Endpoint: &endpointv3.Endpoint{
							Address: &corev3.Address{
								Address: &corev3.Address_SocketAddress{
									SocketAddress: &corev3.SocketAddress{
										Address:       ip,
										PortSpecifier: &corev3.SocketAddress_PortValue{PortValue: port},
									},
								},
							},
						},
					},
				}},
			}},
		},
	}
}

func pbRoute(name, prefix, cluster string) *routev3.RouteConfiguration {
	return &routev3.RouteConfiguration{
		Name: name,
		VirtualHosts: []*routev3.VirtualHost{{
			Name:    "vhost",
			Domains: []string{"*"},
			Routes: []*routev3.Route{{
				Name:  prefix,
				Match: &routev3.RouteMatch{PathSpecifier: &routev3.RouteMatch_Prefix{Prefix: prefix}},
				Action: &routev3.Route_Route{
					Route: &routev3.RouteAction{
						ClusterSpecifier: &routev3.RouteAction_Cluster{Cluster: cluster},
					},
				},
			}},
		}},
	}
}

func TestCoordinatorWarmingAndLastKnownGood(t *testing.T) {
	cm := upstream.NewManager(stats.NewRegistry().Scope(""))
	defer cm.Close()

	if err := cm.AddStatic(config.Cluster{
		Name:     "static_backend",
		Type:     "STATIC",
		LBPolicy: "ROUND_ROBIN",
		LoadAssignment: config.LoadAssignment{
			ClusterName: "static_backend",
			Endpoints: []config.LocalityEndpoints{{
				LBEndpoints: []config.LBEndpoint{{
					Endpoint: config.Endpoint{
						Address: config.Address{
							SocketAddress: config.SocketAddress{Address: "127.0.0.1", PortValue: 9000},
						},
					},
				}},
			}},
		},
	}); err != nil {
		t.Fatalf("AddStatic: %v", err)
	}

	warmingState := map[xds.TypeURL]bool{}
	handle := router.NewProviderHandle(nil)
	coord := New(cm, map[string]*router.ProviderHandle{"ai_routes": handle}, func(t xds.TypeURL, w bool) {
		warmingState[t] = w
	})

	// Apply CDS v1 (c1) + RDS v1 (c1).
	if err := coord.Apply(xds.ClusterType, "v1", []ads.Resource{
		{Name: "c1", Message: pbCluster("c1", "127.0.0.1", 8081)},
	}); err != nil {
		t.Fatalf("Apply CDS v1: %v", err)
	}
	if err := coord.Apply(xds.RouteType, "v1", []ads.Resource{
		{Name: "ai_routes", Message: pbRoute("ai_routes", "/v1", "c1")},
	}); err != nil {
		t.Fatalf("Apply RDS v1: %v", err)
	}
	if warmingState[xds.RouteType] {
		t.Fatal("RDS should not be warming once c1 exists")
	}
	if m := handle.Get().Match(&voyhttp.Request{Path: "/v1/chat"}); m == nil || m.Cluster != "c1" {
		t.Fatalf("expected match c1, got %+v", m)
	}

	// Push RDS v2 referencing c2 before c2 arrives in CDS -> RDS enters warming,
	// and active route handle STILL serves v1 (/v1 -> c1).
	if err := coord.Apply(xds.RouteType, "v2", []ads.Resource{
		{Name: "ai_routes", Message: pbRoute("ai_routes", "/v2", "c2")},
	}); err != nil {
		t.Fatalf("Apply RDS v2: %v", err)
	}
	if !warmingState[xds.RouteType] {
		t.Fatal("expected RDS warming while c2 is missing")
	}
	if m := handle.Get().Match(&voyhttp.Request{Path: "/v1/chat"}); m == nil || m.Cluster != "c1" {
		t.Fatalf("old route should still serve while warming, got %+v", m)
	}
	if m := handle.Get().Match(&voyhttp.Request{Path: "/v2/chat"}); m != nil {
		t.Fatalf("warming route should not be active yet, got %+v", m)
	}

	// Push CDS v2 adding c2 -> staged RDS v2 activates automatically, static_backend preserved.
	if err := coord.Apply(xds.ClusterType, "v2", []ads.Resource{
		{Name: "c1", Message: pbCluster("c1", "127.0.0.1", 8081)},
		{Name: "c2", Message: pbCluster("c2", "127.0.0.1", 8082)},
	}); err != nil {
		t.Fatalf("Apply CDS v2: %v", err)
	}
	if warmingState[xds.RouteType] {
		t.Fatal("expected RDS warming to clear after c2 arrived")
	}
	if m := handle.Get().Match(&voyhttp.Request{Path: "/v2/chat"}); m == nil || m.Cluster != "c2" {
		t.Fatalf("expected v2 route c2 after warming resolved, got %+v", m)
	}
	if cm.Get("static_backend") == nil {
		t.Fatal("static_backend was deleted by CDS update")
	}

	// Illegal CDS trying to overwrite static_backend -> returns error (NACK), active untouched.
	if err := coord.Apply(xds.ClusterType, "v3", []ads.Resource{
		{Name: "static_backend", Message: pbCluster("static_backend", "127.0.0.1", 9999)},
	}); err == nil {
		t.Fatal("expected error when CDS tries to overwrite static cluster")
	}
	if cm.Get("c2") == nil {
		t.Fatal("c2 was lost after NACKed CDS")
	}

	// Illegal RDS (empty cluster) -> returns error (NACK), active route v2 untouched.
	if err := coord.Apply(xds.RouteType, "v3", []ads.Resource{
		{Name: "ai_routes", Message: pbRoute("ai_routes", "/bad", "")},
	}); err == nil {
		t.Fatal("expected error for empty cluster in RDS")
	}
	if m := handle.Get().Match(&voyhttp.Request{Path: "/v2/chat"}); m == nil || m.Cluster != "c2" {
		t.Fatalf("active route should stay intact after NACK, got %+v", m)
	}

	// If CDS removes a cluster still referenced by staged RDS (non-make-before-break),
	// RDS re-enters warming and recovers automatically once the cluster returns.
	if err := coord.Apply(xds.ClusterType, "v4", []ads.Resource{
		{Name: "c1", Message: pbCluster("c1", "127.0.0.1", 8081)},
	}); err != nil {
		t.Fatalf("Apply CDS v4: %v", err)
	}
	if !warmingState[xds.RouteType] {
		t.Fatal("expected RDS warming when referenced cluster c2 was removed by CDS")
	}
	if err := coord.Apply(xds.ClusterType, "v5", []ads.Resource{
		{Name: "c1", Message: pbCluster("c1", "127.0.0.1", 8081)},
		{Name: "c2", Message: pbCluster("c2", "127.0.0.1", 8082)},
	}); err != nil {
		t.Fatalf("Apply CDS v5: %v", err)
	}
	if warmingState[xds.RouteType] {
		t.Fatal("expected RDS warming to clear after c2 was restored")
	}
}

func TestM2DependencyGraphAndDynamicSDS(t *testing.T) {
	cm := upstream.NewManager(stats.NewRegistry().Scope(""))
	defer cm.Close()
	secrets := secret.NewStore()
	cm.SetSecretStore(secrets)
	aigwStore := aigw.NewSnapshotStore()
	handle := router.NewProviderHandle(nil)

	warmingState := map[xds.TypeURL]bool{}
	var secretNamesHistory [][]string

	coord := NewWithOptions(Options{
		Clusters:     cm,
		RouteHandles: map[string]*router.ProviderHandle{"ai_routes": handle},
		Secrets:      secrets,
		AIGW:         aigwStore,
		OnWarming: func(typeURL xds.TypeURL, w bool) {
			warmingState[typeURL] = w
		},
		OnSecretNames: func(names []string) error {
			secretNamesHistory = append(secretNamesHistory, append([]string(nil), names...))
			return nil
		},
	})

	// Build CDS cluster with ProviderClusterConfig metadata.
	c1 := pbCluster("cluster_openai", "127.0.0.1", 8443)
	st, err := structpb.NewStruct(map[string]any{
		"provider":           "openai",
		"base_url":           "https://api.openai.com",
		"api_style":          "API_STYLE_OPENAI_CHAT_COMPLETIONS",
		"supports_streaming": false,
	})
	if err != nil {
		t.Fatal(err)
	}
	c1.Metadata = &corev3.Metadata{
		FilterMetadata: map[string]*structpb.Struct{"go_voy.aigw": st},
	}
	if err := coord.Apply(xds.ClusterType, "v1", []ads.Resource{{Name: "cluster_openai", Message: c1}}); err != nil {
		t.Fatalf("Apply CDS: %v", err)
	}

	// Apply ProviderPool referencing cred/openai-1 -> triggers OnSecretNames and enters warming until SDS arrives.
	pool := &aigwv1.ProviderPool{
		Name:      "pool/openai",
		Selection: aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN,
		Targets: []*aigwv1.ProviderTarget{
			{Name: "t1", Cluster: "cluster_openai", CredentialSecret: "cred/openai-1", Weight: 1, Enabled: true},
		},
	}
	if err := coord.Apply(xds.ProviderPoolType, "v1", []ads.Resource{{Name: pool.Name, Message: pool}}); err != nil {
		t.Fatalf("Apply ProviderPool: %v", err)
	}
	if len(secretNamesHistory) == 0 || len(secretNamesHistory[len(secretNamesHistory)-1]) != 1 || secretNamesHistory[len(secretNamesHistory)-1][0] != "cred/openai-1" {
		t.Fatalf("expected OnSecretNames [cred/openai-1], got %+v", secretNamesHistory)
	}
	if !warmingState[xds.ProviderPoolType] {
		t.Fatal("expected ProviderPool warming while cred/openai-1 is missing")
	}
	if aigwStore.Get() != nil {
		t.Fatal("aigwStore should remain nil while warming")
	}

	// Apply AI RDS route -> stays warming until secret arrives.
	aiAny, err := anypb.New(&aigwv1.AiRouteConfig{ProviderPool: "pool/openai"})
	if err != nil {
		t.Fatal(err)
	}
	rc := &routev3.RouteConfiguration{
		Name: "ai_routes",
		VirtualHosts: []*routev3.VirtualHost{{
			Name:    "vh",
			Domains: []string{"*"},
			Routes: []*routev3.Route{{
				Name:                 "chat",
				Match:                &routev3.RouteMatch{PathSpecifier: &routev3.RouteMatch_Prefix{Prefix: "/v1/"}},
				Action:               &routev3.Route_Route{Route: &routev3.RouteAction{}},
				TypedPerFilterConfig: map[string]*anypb.Any{"go_voy.filters.http.aigw": aiAny},
			}},
		}},
	}
	if err := coord.Apply(xds.RouteType, "v1", []ads.Resource{{Name: "ai_routes", Message: rc}}); err != nil {
		t.Fatalf("Apply RDS: %v", err)
	}
	if !warmingState[xds.RouteType] || handle.Get() != nil {
		t.Fatal("expected RDS warming and nil handle before SDS arrives")
	}

	// Deliver SDS secret -> warming clears, RuntimeSnapshot and RouteProvider both publish!
	sec := &tlsv3.Secret{
		Name: "cred/openai-1",
		Type: &tlsv3.Secret_GenericSecret{
			GenericSecret: &tlsv3.GenericSecret{
				Secret: &corev3.DataSource{
					Specifier: &corev3.DataSource_InlineBytes{InlineBytes: []byte("sk-test")},
				},
			},
		},
	}
	if err := coord.Apply(xds.SecretType, "v1", []ads.Resource{{Name: sec.Name, Message: sec}}); err != nil {
		t.Fatalf("Apply SDS: %v", err)
	}
	if warmingState[xds.ProviderPoolType] || warmingState[xds.RouteType] {
		t.Fatalf("expected warming cleared, got %+v", warmingState)
	}
	if aigwStore.Get() == nil || aigwStore.Get().Pools["pool/openai"] == nil {
		t.Fatalf("expected RuntimeSnapshot published, got %+v", aigwStore.Get())
	}
	if handle.Get() == nil || handle.Get().Match(&voyhttp.Request{Path: "/v1/chat/completions"}) == nil {
		t.Fatal("expected AI route published in RouteProvider")
	}

	// Bad FallbackPolicy must NACK (error) and preserve active snapshot.
	badFB := &aigwv1.FallbackPolicy{Name: "fallback/bad"}
	if err := coord.Apply(xds.FallbackPolicyType, "v2", []ads.Resource{{Name: badFB.Name, Message: badFB}}); err == nil {
		t.Fatal("expected invalid FallbackPolicy to return error (NACK)")
	}
	if aigwStore.Get() == nil || aigwStore.Get().Pools["pool/openai"] == nil {
		t.Fatal("active RuntimeSnapshot damaged after NACK")
	}
}

func TestM3ResourcesWarmingAndImmediateDisable(t *testing.T) {
	cm := upstream.NewManager(stats.NewRegistry().Scope(""))
	defer cm.Close()
	secrets := secret.NewStore()
	aigwStore := aigw.NewSnapshotStore()
	handle := router.NewProviderHandle(nil)

	warmingState := map[xds.TypeURL]bool{}
	var secretNamesHistory [][]string

	coord := NewWithOptions(Options{
		Clusters:     cm,
		RouteHandles: map[string]*router.ProviderHandle{"ai_routes": handle},
		Secrets:      secrets,
		AIGW:         aigwStore,
		OnWarming: func(typeURL xds.TypeURL, w bool) {
			warmingState[typeURL] = w
		},
		OnSecretNames: func(names []string) error {
			secretNamesHistory = append(secretNamesHistory, append([]string(nil), names...))
			return nil
		},
	})

	// Push VirtualKey before TeamMember / HMAC secret / policies -> warming & triggers dynamic SDS.
	vk := &aigwv1.VirtualKeyConfig{
		Name:     "vk/vk_0123456789abcdef",
		KeyId:    "vk_0123456789abcdef",
		TeamId:   "team_alpha",
		MemberId: "member_001",
		Status:   aigwv1.Status_STATUS_ACTIVE,
		Verifier: &aigwv1.VirtualKeyVerifier{
			Algorithm:  aigwv1.VirtualKeyVerifier_ALGORITHM_HMAC_SHA256,
			Version:    1,
			SecretName: "aigw/vkey-hmac",
			Digest:     make([]byte, 32),
		},
		AllowedModels:   []string{"*"},
		AllowedRoutes:   []string{"*"},
		RateLimitPolicy: "ratelimit/std",
		QuotaPolicy:     "quota/daily",
	}
	if err := coord.Apply(xds.VirtualKeyType, "v1", []ads.Resource{{Name: vk.Name, Message: vk}}); err != nil {
		t.Fatalf("Apply VirtualKey: %v", err)
	}
	if !warmingState[xds.VirtualKeyType] || aigwStore.Get() != nil {
		t.Fatal("expected VirtualKey warming while dependencies are missing")
	}
	if len(secretNamesHistory) == 0 || secretNamesHistory[len(secretNamesHistory)-1][0] != "aigw/vkey-hmac" {
		t.Fatalf("expected OnSecretNames [aigw/vkey-hmac], got %+v", secretNamesHistory)
	}

	// Push TeamMember, RateLimitPolicy, QuotaPolicy, and HMAC SDS secret -> snapshot publishes!
	tm := &aigwv1.TeamMemberConfig{
		Name:     "tm/team_alpha/member_001",
		TeamId:   "team_alpha",
		MemberId: "member_001",
		Role:     aigwv1.Role_ROLE_MEMBER,
		Status:   aigwv1.Status_STATUS_ACTIVE,
	}
	if err := coord.Apply(xds.TeamMemberType, "v1", []ads.Resource{{Name: tm.Name, Message: tm}}); err != nil {
		t.Fatal(err)
	}
	qpm := uint64(60)
	rl := &aigwv1.RateLimitPolicy{
		Name:        "ratelimit/std",
		Scope:       aigwv1.RateLimitPolicy_SCOPE_KEY,
		Qpm:         &qpm,
		FailureMode: aigwv1.FailureMode_FAIL_CLOSED,
		Backend:     aigwv1.RateLimitPolicy_BACKEND_REDIS,
	}
	if err := coord.Apply(xds.RateLimitPolicyType, "v1", []ads.Resource{{Name: rl.Name, Message: rl}}); err != nil {
		t.Fatal(err)
	}
	q := &aigwv1.QuotaPolicy{
		Name:           "quota/daily",
		Period:         aigwv1.QuotaPolicy_PERIOD_DAILY,
		Timezone:       "UTC",
		Unit:           aigwv1.QuotaPolicy_UNIT_TOKENS,
		HardLimit:      10000,
		MaxReservation: 1000,
		FailureMode:    aigwv1.FailureMode_FAIL_CLOSED,
	}
	if err := coord.Apply(xds.QuotaPolicyType, "v1", []ads.Resource{{Name: q.Name, Message: q}}); err != nil {
		t.Fatal(err)
	}
	sec := &tlsv3.Secret{
		Name: "aigw/vkey-hmac",
		Type: &tlsv3.Secret_GenericSecret{
			GenericSecret: &tlsv3.GenericSecret{
				Secret: &corev3.DataSource{
					Specifier: &corev3.DataSource_InlineBytes{InlineBytes: []byte("hmac-secret-key")},
				},
			},
		},
	}
	if err := coord.Apply(xds.SecretType, "v1", []ads.Resource{{Name: sec.Name, Message: sec}}); err != nil {
		t.Fatal(err)
	}
	if warmingState[xds.VirtualKeyType] || aigwStore.Get() == nil {
		t.Fatalf("expected snapshot published once all M3 dependencies ready")
	}

	// Disabling VirtualKey must immediately publish updated snapshot (no warming stall).
	vkDisabled := &aigwv1.VirtualKeyConfig{
		Name:     vk.Name,
		KeyId:    vk.KeyId,
		TeamId:   vk.TeamId,
		MemberId: vk.MemberId,
		Status:   aigwv1.Status_STATUS_DISABLED,
		Verifier: vk.Verifier,
	}
	if err := coord.Apply(xds.VirtualKeyType, "v2", []ads.Resource{{Name: vkDisabled.Name, Message: vkDisabled}}); err != nil {
		t.Fatal(err)
	}
	if warmingState[xds.VirtualKeyType] {
		t.Fatal("disabling VirtualKey must not enter warming")
	}
	if aigwStore.Get().VirtualKeys[vk.KeyId].Status != aigw.StatusDisabled {
		t.Fatal("disabled status did not immediately publish to RuntimeSnapshot")
	}
}
