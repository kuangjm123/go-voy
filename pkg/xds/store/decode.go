package store

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/aigw"
	"go-voy/pkg/config"
	"go-voy/pkg/routegroup"
	"go-voy/pkg/secret"
)

type storedRoute struct {
	key             string
	routeConfigName string
	vhostName       string
	domains         []string
	order           uint32
	route           config.Route
}

func decodeSecretResource(pb *aigwv1.SecretResource) (secret.Entry, error) {
	if pb == nil || pb.GetName() == "" {
		return secret.Entry{}, fmt.Errorf("secret: name is required")
	}
	name := pb.GetName()
	switch pb.GetKind() {
	case aigwv1.SecretResource_KIND_GENERIC:
		raw := pb.GetGenericSecret()
		if len(raw) == 0 {
			return secret.Entry{}, fmt.Errorf("secret %q: generic_secret is empty", name)
		}
		e := secret.Entry{
			Name:    name,
			Kind:    secret.KindGeneric,
			Generic: append([]byte(nil), raw...),
		}
		e.SetDigest(secret.ComputeDigest(secret.KindGeneric, raw))
		return e, nil

	case aigwv1.SecretResource_KIND_TLS_CERTIFICATE:
		certPEM := pb.GetTlsCertPem()
		keyPEM := pb.GetTlsKeyPem()
		if len(certPEM) == 0 || len(keyPEM) == 0 {
			return secret.Entry{}, fmt.Errorf("secret %q: tls_cert_pem and tls_key_pem are required", name)
		}
		cert, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			return secret.Entry{}, fmt.Errorf("secret %q: invalid x509 key pair", name)
		}
		e := secret.Entry{
			Name: name,
			Kind: secret.KindTLSCertificate,
			Cert: cert,
		}
		e.SetDigest(secret.ComputeDigest(secret.KindTLSCertificate, certPEM, keyPEM))
		return e, nil

	case aigwv1.SecretResource_KIND_VALIDATION_CONTEXT:
		caPEM := pb.GetTrustedCaPem()
		if len(caPEM) == 0 {
			return secret.Entry{}, fmt.Errorf("secret %q: trusted_ca_pem is empty", name)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return secret.Entry{}, fmt.Errorf("secret %q: invalid PEM in trusted_ca_pem", name)
		}
		e := secret.Entry{
			Name:    name,
			Kind:    secret.KindValidationContext,
			RootCAs: pool,
		}
		e.SetDigest(secret.ComputeDigest(secret.KindValidationContext, caPEM))
		return e, nil

	default:
		return secret.Entry{}, fmt.Errorf("secret %q: unsupported kind %v", name, pb.GetKind())
	}
}

func decodeClusterResource(pb *aigwv1.ClusterResource, sec *aigw.SecurityPolicy) (config.Cluster, error) {
	if pb == nil || pb.GetName() == "" {
		return config.Cluster{}, fmt.Errorf("cluster: name is required")
	}
	dt := strings.ToUpper(strings.TrimSpace(pb.GetDiscoveryType()))
	if dt == "" {
		dt = "STATIC"
	}
	switch dt {
	case "STATIC", "STRICT_DNS", "EDS":
	default:
		return config.Cluster{}, fmt.Errorf("cluster %q: unsupported discovery_type %q", pb.GetName(), dt)
	}

	lb := strings.ToUpper(strings.TrimSpace(pb.GetLbPolicy()))
	if lb == "" {
		lb = "ROUND_ROBIN"
	}

	cfg := config.Cluster{
		Name:                     pb.GetName(),
		Type:                     dt,
		EDSServiceName:           pb.GetEdsServiceName(),
		LBPolicy:                 lb,
		MaxConnections:           int(pb.GetMaxConnections()),
		MaxRequestsPerConnection: int(pb.GetMaxRequestsPerConn()),
	}
	if cfg.Type == "EDS" && cfg.EDSServiceName == "" {
		cfg.EDSServiceName = cfg.Name
	}
	if pb.GetConnectTimeout() != nil && pb.GetConnectTimeout().AsDuration() > 0 {
		cfg.ConnectTimeout = config.Duration(pb.GetConnectTimeout().AsDuration())
	}
	if cfg.Type != "EDS" {
		cfg.LoadAssignment = decodeSocketEndpoints(cfg.Name, pb.GetStaticEndpoints())
	}

	if pb.GetTlsEnabled() || pb.GetTlsSni() != "" || pb.GetTlsClientCertSecret() != "" || pb.GetTlsValidationSecret() != "" {
		cfg.TLS = &config.UpstreamTLSConfig{
			Enabled:                 true,
			SNI:                     pb.GetTlsSni(),
			ClientCertificateSecret: pb.GetTlsClientCertSecret(),
			ValidationContextSecret: pb.GetTlsValidationSecret(),
			UseSystemRoots:          pb.GetTlsValidationSecret() == "",
		}
	}

	if prov := pb.GetProvider(); prov != nil {
		if err := aigwv1.ValidateProviderClusterConfig(prov); err != nil {
			return config.Cluster{}, fmt.Errorf("cluster %q: %w", cfg.Name, err)
		}
		cfg.Provider = &config.ProviderClusterMeta{
			Provider:          prov.GetProvider(),
			BaseURL:           prov.GetBaseUrl(),
			APIStyle:          prov.GetApiStyle().String(),
			SupportsStreaming: prov.GetSupportsStreaming(),
		}
	}

	if sec != nil {
		if cfg.Provider != nil {
			if err := sec.BaseURL.Validate(cfg.Provider.BaseURL); err != nil {
				return config.Cluster{}, fmt.Errorf("cluster %q: %w", cfg.Name, err)
			}
		}
		if sec.BaseURL.BlockPrivateIPs {
			if err := validateLoadAssignmentSecurity(cfg.LoadAssignment, sec); err != nil {
				return config.Cluster{}, fmt.Errorf("cluster %q: %w", cfg.Name, err)
			}
		}
	}
	return cfg, nil
}

func decodeEndpointResource(pb *aigwv1.EndpointResource, sec *aigw.SecurityPolicy) (config.LoadAssignment, error) {
	if pb == nil || pb.GetClusterName() == "" {
		return config.LoadAssignment{}, fmt.Errorf("endpoint: cluster_name is required")
	}
	la := decodeSocketEndpoints(pb.GetClusterName(), pb.GetEndpoints())
	if err := validateLoadAssignmentSecurity(la, sec); err != nil {
		return config.LoadAssignment{}, err
	}
	return la, nil
}

func decodeSocketEndpoints(clusterName string, eps []*aigwv1.SocketEndpoint) config.LoadAssignment {
	type locKey struct{ r, z, sz string }
	groups := make(map[locKey]*config.LocalityEndpoints)
	var order []locKey

	for _, ep := range eps {
		if !ep.GetEnabled() && ep.GetWeight() == 0 && ep.GetAddress() == "" {
			continue
		}
		if !ep.GetEnabled() {
			continue
		}
		w := ep.GetWeight()
		if w == 0 {
			w = 1
		}
		lk := locKey{ep.GetRegion(), ep.GetZone(), ep.GetSubZone()}
		g, ok := groups[lk]
		if !ok {
			g = &config.LocalityEndpoints{
				Locality: config.Locality{
					Region:  lk.r,
					Zone:    lk.z,
					SubZone: lk.sz,
				},
			}
			groups[lk] = g
			order = append(order, lk)
		}
		var md map[string]string
		if len(ep.GetMetadata()) > 0 {
			md = make(map[string]string, len(ep.GetMetadata()))
			for k, v := range ep.GetMetadata() {
				md[k] = v
			}
		}
		g.LBEndpoints = append(g.LBEndpoints, config.LBEndpoint{
			Endpoint: config.Endpoint{
				Address: config.Address{
					SocketAddress: config.SocketAddress{
						Address:   ep.GetAddress(),
						PortValue: ep.GetPort(),
					},
				},
			},
			Weight:   w,
			Metadata: md,
		})
	}

	out := config.LoadAssignment{ClusterName: clusterName}
	for _, lk := range order {
		out.Endpoints = append(out.Endpoints, *groups[lk])
	}
	return out
}

func validateLoadAssignmentSecurity(la config.LoadAssignment, sec *aigw.SecurityPolicy) error {
	if sec == nil || !sec.BaseURL.BlockPrivateIPs {
		return nil
	}
	for _, loc := range la.Endpoints {
		for _, ep := range loc.LBEndpoints {
			if err := aigw.ValidateEndpointHost(ep.Endpoint.Address.SocketAddress.Address, true); err != nil {
				return fmt.Errorf("endpoint %q: %w", ep.Endpoint.Address.SocketAddress.Address, err)
			}
		}
	}
	return nil
}

func decodeRouteResource(key string, pb *aigwv1.RouteResource) (*storedRoute, error) {
	if pb == nil || pb.GetRouteConfigName() == "" {
		return nil, fmt.Errorf("route %q: route_config_name is required", key)
	}
	vhName := pb.GetVhostName()
	if vhName == "" {
		vhName = "default"
	}
	domains := append([]string(nil), pb.GetDomains()...)
	if len(domains) == 0 {
		domains = []string{"*"}
	}

	var match config.RouteMatch
	if m := pb.GetMatch(); m != nil {
		match.Prefix = m.GetPrefix()
		match.Path = m.GetPath()
		match.Regex = m.GetRegex()
		if match.Regex != "" {
			if _, err := regexp.Compile(match.Regex); err != nil {
				return nil, fmt.Errorf("route %q: invalid match regex %q: %w", key, match.Regex, err)
			}
		}
		for _, h := range m.GetHeaders() {
			if h.GetRegexMatch() != "" {
				if _, err := regexp.Compile(h.GetRegexMatch()); err != nil {
					return nil, fmt.Errorf("route %q: invalid header regex %q: %w", key, h.GetRegexMatch(), err)
				}
			}
			var pm *bool
			if h.PresentMatch != nil {
				v := *h.PresentMatch
				pm = &v
			}
			match.Headers = append(match.Headers, config.HeaderMatcher{
				Name:         h.GetName(),
				ExactMatch:   h.GetExactMatch(),
				PrefixMatch:  h.GetPrefixMatch(),
				SuffixMatch:  h.GetSuffixMatch(),
				RegexMatch:   h.GetRegexMatch(),
				PresentMatch: pm,
			})
		}
	}

	action := config.RouteAction{
		Cluster:                 pb.GetCluster(),
		PrefixRewrite:           pb.GetPrefixRewrite(),
		HostRewrite:             pb.GetHostRewrite(),
		RequestHeadersToRemove:  append([]string(nil), pb.GetRequestHeadersToRemove()...),
		ResponseHeadersToRemove: append([]string(nil), pb.GetResponseHeadersToRemove()...),
	}
	if pb.GetTimeout() != nil && pb.GetTimeout().AsDuration() > 0 {
		action.Timeout = config.Duration(pb.GetTimeout().AsDuration())
	}
	if len(pb.GetRequestHeadersToAdd()) > 0 {
		action.RequestHeadersToAdd = make(map[string]string, len(pb.GetRequestHeadersToAdd()))
		for k, v := range pb.GetRequestHeadersToAdd() {
			action.RequestHeadersToAdd[k] = v
		}
	}
	if len(pb.GetResponseHeadersToAdd()) > 0 {
		action.ResponseHeadersToAdd = make(map[string]string, len(pb.GetResponseHeadersToAdd()))
		for k, v := range pb.GetResponseHeadersToAdd() {
			action.ResponseHeadersToAdd[k] = v
		}
	}
	if rp := pb.GetRetryPolicy(); rp != nil {
		action.RetryPolicy = &config.RetryPolicy{
			RetryOn:    rp.GetRetryOn(),
			NumRetries: rp.GetNumRetries(),
		}
		if rp.GetPerTryTimeout() != nil && rp.GetPerTryTimeout().AsDuration() > 0 {
			action.RetryPolicy.PerTryTimeout = config.Duration(rp.GetPerTryTimeout().AsDuration())
		}
	}
	if ai := pb.GetAi(); ai != nil {
		if err := aigwv1.ValidateAiRouteConfig(ai); err != nil {
			return nil, fmt.Errorf("route %q: %w", key, err)
		}
		var mrs []config.ModelRoute
		for _, mr := range ai.GetModelRoutes() {
			mrs = append(mrs, config.ModelRoute{
				Model:        mr.GetModel(),
				ProviderPool: mr.GetProviderPool(),
			})
		}
		action.AI = &config.AIRouteConfig{
			ProviderPool:      ai.GetProviderPool(),
			FallbackPolicy:    ai.GetFallbackPolicy(),
			RateLimitPolicies: append([]string(nil), ai.GetRateLimitPolicies()...),
			ModelRoutes:       mrs,
			UpstreamModel:     ai.GetUpstreamModel(),
			AllowStreaming:    ai.GetAllowStreaming(),
		}
	}

	return &storedRoute{
		key:             key,
		routeConfigName: pb.GetRouteConfigName(),
		vhostName:       vhName,
		domains:         domains,
		order:           pb.GetOrder(),
		route: config.Route{
			Name:  pb.GetName(),
			Match: match,
			Route: action,
		},
	}, nil
}

func decodeListenerResource(pb *aigwv1.ListenerResource) (config.Listener, string, error) {
	if pb == nil || pb.GetName() == "" {
		return config.Listener{}, "", fmt.Errorf("listener: name is required")
	}
	port := pb.GetPort()
	if port == 0 || port > 65535 {
		return config.Listener{}, "", fmt.Errorf("listener %q: invalid port %d", pb.GetName(), port)
	}
	addr := pb.GetAddress()
	if addr == "" {
		addr = "0.0.0.0"
	}

	enableAI := true
	if pb.EnableAiGateway != nil {
		enableAI = *pb.EnableAiGateway
	}
	var httpFilters []map[string]any
	if enableAI {
		httpFilters = append(httpFilters, map[string]any{"name": "go_voy.filters.http.aigw"})
	}
	httpFilters = append(httpFilters, map[string]any{"name": "envoy.filters.http.router"})

	cfgMap := map[string]any{
		"stat_prefix":  pb.GetName(),
		"server_name":  "go-voy",
		"http_filters": httpFilters,
	}
	if pb.GetRequestTimeout() != nil && pb.GetRequestTimeout().AsDuration() > 0 {
		cfgMap["request_timeout"] = pb.GetRequestTimeout().AsDuration().String()
	}
	if pb.GetIdleTimeout() != nil && pb.GetIdleTimeout().AsDuration() > 0 {
		cfgMap["idle_timeout"] = pb.GetIdleTimeout().AsDuration().String()
	}
	if rcName := pb.GetRouteConfigName(); rcName != "" {
		cfgMap["rds"] = map[string]any{
			"route_config_name": rcName,
			"ads":               true,
		}
	}
	var hcmNode yaml.Node
	if err := hcmNode.Encode(cfgMap); err != nil {
		return config.Listener{}, "", fmt.Errorf("listener %q: encode hcm: %w", pb.GetName(), err)
	}

	chain := config.FilterChain{
		Name: "default",
		Filters: []config.FilterConfig{{
			Name:        "envoy.filters.network.http_connection_manager",
			TypedConfig: hcmNode,
		}},
	}
	if len(pb.GetServerNames()) > 0 {
		chain.Match = &config.FilterChainMatch{
			ServerNames: append([]string(nil), pb.GetServerNames()...),
		}
	}

	var tlsCfg *config.DownstreamTLSConfig
	if pb.GetTlsCertSecret() != "" || pb.GetClientCaSecret() != "" {
		tlsCfg = &config.DownstreamTLSConfig{
			Enabled:                 true,
			ServerCertificateSecret: pb.GetTlsCertSecret(),
			ValidationContextSecret: pb.GetClientCaSecret(),
			RequireClientCert:       pb.GetRequireClientCert(),
			ALPNProtocols:           []string{"h2", "http/1.1"},
		}
		chain.TLS = tlsCfg
	}

	out := config.Listener{
		Name:                     pb.GetName(),
		Address:                  fmt.Sprintf("%s:%d", addr, port),
		TLS:                      tlsCfg,
		MaxConcurrentConnections: int(pb.GetMaxConcurrentConnections()),
		FilterChains:             []config.FilterChain{chain},
	}
	out.ApplyDefaults()
	return out, pb.GetRouteConfigName(), nil
}

func decodeProviderPool(pb *aigwv1.ProviderPool) (*aigw.ProviderPool, error) {
	if pb == nil {
		return nil, fmt.Errorf("provider_pool: nil message")
	}
	if err := aigwv1.ValidateProviderPool(pb); err != nil {
		return nil, err
	}
	var sel aigw.TargetSelectionPolicy
	switch pb.GetSelection() {
	case aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN:
		sel = aigw.SelectionWeightedRoundRobin
	case aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_RANDOM:
		sel = aigw.SelectionWeightedRandom
	default:
		return nil, fmt.Errorf("provider_pool %q: unsupported selection %s", pb.GetName(), pb.GetSelection())
	}

	targets := make([]aigw.ProviderTarget, 0, len(pb.GetTargets()))
	for _, t := range pb.GetTargets() {
		w := t.GetWeight()
		if w == 0 {
			w = 1
		}
		models := make([]aigw.ModelMapping, 0, len(t.GetModels()))
		for _, m := range t.GetModels() {
			models = append(models, aigw.ModelMapping{
				RequestedModel: m.GetRequestedModel(),
				UpstreamModel:  m.GetUpstreamModel(),
			})
		}
		targets = append(targets, aigw.ProviderTarget{
			Name:             t.GetName(),
			Cluster:          t.GetCluster(),
			CredentialSecret: t.GetCredentialSecret(),
			Weight:           w,
			Models:           models,
			Enabled:          t.GetEnabled(),
		})
	}

	var cd *aigw.CooldownConfig
	if pb.GetCooldown() != nil {
		codes := make([]int, 0, len(pb.GetCooldown().GetStatusCodes()))
		for _, c := range pb.GetCooldown().GetStatusCodes() {
			codes = append(codes, int(c))
		}
		if len(codes) == 0 {
			codes = []int{429}
		}
		scope := aigw.CooldownProviderCredential
		switch pb.GetCooldown().GetScope() {
		case aigwv1.CooldownScope_COOLDOWN_PROVIDER:
			scope = aigw.CooldownProvider
		case aigwv1.CooldownScope_COOLDOWN_CREDENTIAL:
			scope = aigw.CooldownCredential
		case aigwv1.CooldownScope_COOLDOWN_MODEL:
			scope = aigw.CooldownModel
		}
		cd = &aigw.CooldownConfig{
			Duration:    pb.GetCooldown().GetDuration().AsDuration(),
			StatusCodes: codes,
			Scope:       scope,
		}
	}
	return &aigw.ProviderPool{
		Name:      pb.GetName(),
		Targets:   targets,
		Selection: sel,
		Cooldown:  cd,
	}, nil
}

func decodeFallbackPolicy(pb *aigwv1.FallbackPolicy, sec *aigw.SecurityPolicy) (*aigw.FallbackPolicy, error) {
	if pb == nil {
		return nil, fmt.Errorf("fallback_policy: nil message")
	}
	if err := aigwv1.ValidateFallbackPolicy(pb); err != nil {
		return nil, err
	}
	triggers := make([]aigw.FallbackTrigger, 0, len(pb.GetTriggers()))
	for _, tr := range pb.GetTriggers() {
		switch tr {
		case aigwv1.FallbackTrigger_TRIGGER_RATE_LIMITED:
			triggers = append(triggers, aigw.TriggerRateLimited)
		case aigwv1.FallbackTrigger_TRIGGER_SERVER_ERROR:
			triggers = append(triggers, aigw.TriggerServerError)
		case aigwv1.FallbackTrigger_TRIGGER_CONNECT_FAILURE:
			triggers = append(triggers, aigw.TriggerConnectFailure)
		case aigwv1.FallbackTrigger_TRIGGER_RESET:
			triggers = append(triggers, aigw.TriggerReset)
		case aigwv1.FallbackTrigger_TRIGGER_TIMEOUT:
			triggers = append(triggers, aigw.TriggerTimeout)
		default:
			return nil, fmt.Errorf("fallback_policy %q: unsupported trigger %s", pb.GetName(), tr)
		}
	}
	retriable := make([]int, 0, len(pb.GetRetriableStatusCodes()))
	for _, c := range pb.GetRetriableStatusCodes() {
		retriable = append(retriable, int(c))
	}
	if len(retriable) == 0 {
		retriable = []int{500, 502, 503, 504}
	}
	out := &aigw.FallbackPolicy{
		Name:                    pb.GetName(),
		Triggers:                triggers,
		TargetRefs:              append([]string(nil), pb.GetTargetRefs()...),
		MaxAttempts:             int(pb.GetMaxAttempts()),
		RespectRetryAfter:       pb.GetRespectRetryAfter(),
		AllowRetryNonIdempotent: pb.GetAllowRetryNonIdempotent(),
		RetriableStatusCodes:    retriable,
	}
	if pb.GetTotalTimeout() != nil {
		out.TotalTimeout = pb.GetTotalTimeout().AsDuration()
	}
	if pb.GetPerTryTimeout() != nil {
		out.PerTryTimeout = pb.GetPerTryTimeout().AsDuration()
	}
	if pb.GetMaxRetryAfter() != nil {
		out.MaxRetryAfter = pb.GetMaxRetryAfter().AsDuration()
	}
	if sec != nil {
		if sec.MaxFallbackAttempts > 0 && out.MaxAttempts > sec.MaxFallbackAttempts {
			return nil, fmt.Errorf("fallback %q max_attempts %d exceeds security ceiling %d", out.Name, out.MaxAttempts, sec.MaxFallbackAttempts)
		}
		if sec.MaxRetryAfter > 0 && out.MaxRetryAfter > sec.MaxRetryAfter {
			return nil, fmt.Errorf("fallback %q max_retry_after %s exceeds security ceiling %s", out.Name, out.MaxRetryAfter, sec.MaxRetryAfter)
		}
	}
	return out, nil
}

func decodePriority(p aigwv1.TrafficPriority) aigw.TrafficPriority {
	switch p {
	case aigwv1.TrafficPriority_PRIORITY_P0_CRITICAL:
		return aigw.PriorityP0Critical
	case aigwv1.TrafficPriority_PRIORITY_P2_BATCH:
		return aigw.PriorityP2Batch
	case aigwv1.TrafficPriority_PRIORITY_P1_NORMAL:
		return aigw.PriorityP1Normal
	default:
		return 0
	}
}

func decodeEnforcementMode(m aigwv1.EnforcementMode) aigw.EnforcementMode {
	if m == aigwv1.EnforcementMode_ENFORCEMENT_SHADOW {
		return aigw.EnforcementShadow
	}
	return aigw.EnforcementEnforce
}

func decodeTeamConfig(pb *aigwv1.TeamConfig) (*aigw.Team, error) {
	if pb == nil {
		return nil, fmt.Errorf("team_config: nil message")
	}
	if err := aigwv1.ValidateTeamConfig(pb); err != nil {
		return nil, err
	}
	st := aigw.StatusActive
	if pb.GetStatus() == aigwv1.Status_STATUS_DISABLED {
		st = aigw.StatusDisabled
	}
	prio := decodePriority(pb.GetPriority())
	if prio == 0 {
		prio = aigw.PriorityP1Normal
	}
	return &aigw.Team{
		Name:              pb.GetName(),
		TeamID:            pb.GetTeamId(),
		Status:            st,
		Priority:          prio,
		RateLimitPolicies: append([]string(nil), pb.GetRateLimitPolicies()...),
		QuotaPolicies:     append([]string(nil), pb.GetQuotaPolicies()...),
	}, nil
}

func decodePricingCatalog(pb *aigwv1.PricingCatalog) (*aigw.PricingCatalog, *aigw.RuntimePricing, error) {
	if pb == nil {
		return nil, nil, fmt.Errorf("pricing_catalog: nil message")
	}
	if err := aigwv1.ValidatePricingCatalog(pb); err != nil {
		return nil, nil, err
	}
	cat := &aigw.PricingCatalog{
		Name:                     pb.GetName(),
		PricingVersion:           pb.GetPricingVersion(),
		BaseCurrency:             pb.GetBaseCurrency(),
		UnpricedModelPolicy:      aigw.UnpricedModelPolicy(pb.GetUnpricedModelPolicy()),
		DefaultInputMicrosPer1M:  pb.GetDefaultInputMicrosPer_1M(),
		DefaultOutputMicrosPer1M: pb.GetDefaultOutputMicrosPer_1M(),
		CatalogJSON:              append([]byte(nil), pb.GetCatalogJson()...),
	}
	rp, err := aigw.NewRuntimePricing(cat)
	if err != nil {
		return nil, nil, fmt.Errorf("pricing_catalog %q: %w", pb.GetName(), err)
	}
	return cat, rp, nil
}

func decodeTeamMember(pb *aigwv1.TeamMemberConfig) (*aigw.TeamMember, error) {
	if pb == nil {
		return nil, fmt.Errorf("team_member: nil message")
	}
	if err := aigwv1.ValidateTeamMemberConfig(pb); err != nil {
		return nil, err
	}
	role := aigw.Role(0)
	switch pb.GetRole() {
	case aigwv1.Role_ROLE_OWNER:
		role = aigw.RoleOwner
	case aigwv1.Role_ROLE_ADMIN:
		role = aigw.RoleAdmin
	case aigwv1.Role_ROLE_MEMBER:
		role = aigw.RoleMember
	case aigwv1.Role_ROLE_VIEWER:
		role = aigw.RoleViewer
	}
	st := aigw.StatusActive
	if pb.GetStatus() == aigwv1.Status_STATUS_DISABLED {
		st = aigw.StatusDisabled
	}
	return &aigw.TeamMember{
		Name:              pb.GetName(),
		TeamID:            pb.GetTeamId(),
		MemberID:          pb.GetMemberId(),
		UserID:            pb.GetUserId(),
		Role:              role,
		Status:            st,
		RateLimitPolicies: append([]string(nil), pb.GetRateLimitPolicies()...),
		QuotaPolicies:     append([]string(nil), pb.GetQuotaPolicies()...),
	}, nil
}

func decodeVirtualKey(pb *aigwv1.VirtualKeyConfig) (*aigw.VirtualKey, error) {
	if pb == nil {
		return nil, fmt.Errorf("virtual_key: nil message")
	}
	if err := aigwv1.ValidateVirtualKeyConfig(pb); err != nil {
		return nil, err
	}
	st := aigw.StatusActive
	if pb.GetStatus() == aigwv1.Status_STATUS_DISABLED {
		st = aigw.StatusDisabled
	}
	return &aigw.VirtualKey{
		Name:     pb.GetName(),
		KeyID:    pb.GetKeyId(),
		TeamID:   pb.GetTeamId(),
		MemberID: pb.GetMemberId(),
		Status:   st,
		Verifier: aigw.VirtualKeyVerifier{
			Version:    pb.GetVerifier().GetVersion(),
			SecretName: pb.GetVerifier().GetSecretName(),
			Digest:     append([]byte(nil), pb.GetVerifier().GetDigest()...),
		},
		AllowedModels:        append([]string(nil), pb.GetAllowedModels()...),
		AllowedRoutes:        append([]string(nil), pb.GetAllowedRoutes()...),
		RateLimitPolicies:    append([]string(nil), pb.GetRateLimitPolicies()...),
		PriorityOverride:     decodePriority(pb.GetPriorityOverride()),
		LifetimeBudgetMicros: pb.GetLifetimeBudgetMicros(),
	}, nil
}

func decodeRateLimit(pb *aigwv1.RateLimitPolicy) (*aigw.RateLimitPolicy, error) {
	if pb == nil {
		return nil, fmt.Errorf("rate_limit_policy: nil message")
	}
	if err := aigwv1.ValidateRateLimitPolicy(pb); err != nil {
		return nil, err
	}
	fm := aigw.FailClosed
	if pb.GetFailureMode() == aigwv1.FailureMode_FAIL_OPEN {
		fm = aigw.FailOpen
	}
	est := aigw.EstimationCharsDiv4
	switch pb.GetEstimation() {
	case aigwv1.TokenEstimationStrategy_ESTIMATION_MAX_TOKENS_ONLY:
		est = aigw.EstimationMaxTokensOnly
	case aigwv1.TokenEstimationStrategy_ESTIMATION_PROVIDER_TOKENIZER:
		est = aigw.EstimationProviderTokenizer
	}
	backend := aigw.BackendRedis
	if pb.GetBackend() == aigwv1.RateLimitPolicy_BACKEND_LOCAL {
		backend = aigw.BackendLocal
	}
	out := &aigw.RateLimitPolicy{
		Name:            pb.GetName(),
		FailureMode:     fm,
		Estimation:      est,
		Backend:         backend,
		EnforcementMode: decodeEnforcementMode(pb.GetEnforcementMode()),
	}
	if pb.Qpm != nil {
		v := *pb.Qpm
		out.QPM = &v
	}
	if pb.Burst != nil {
		v := *pb.Burst
		out.Burst = &v
	}
	if pb.Tpm != nil {
		v := *pb.Tpm
		out.TPM = &v
	}
	if pb.Concurrency != nil {
		v := *pb.Concurrency
		out.Concurrency = &v
	}
	if pb.GetOperationTimeout() != nil {
		out.OperationTimeout = pb.GetOperationTimeout().AsDuration()
	}
	if mm := pb.GetModelMatch(); mm != nil && (len(mm.GetModels()) > 0 || mm.GetPerModel()) {
		out.ModelMatch = &aigw.ModelMatch{
			Models:     append([]string(nil), mm.GetModels()...),
			BucketName: mm.GetBucketName(),
			PerModel:   mm.GetPerModel(),
		}
	}
	return out, nil
}

func decodeQuota(pb *aigwv1.QuotaPolicy) (*aigw.QuotaPolicy, error) {
	if pb == nil {
		return nil, fmt.Errorf("quota_policy: nil message")
	}
	if err := aigwv1.ValidateQuotaPolicy(pb); err != nil {
		return nil, err
	}
	tz := pb.GetTimezone()
	if tz == "" {
		tz = "UTC"
	}
	period := aigw.PeriodDaily
	switch pb.GetPeriod() {
	case aigwv1.QuotaPolicy_PERIOD_MONTHLY:
		period = aigw.PeriodMonthly
	case aigwv1.QuotaPolicy_PERIOD_LIFETIME:
		period = aigw.PeriodLifetime
	}
	unit := aigw.UnitTokens
	if pb.GetUnit() == aigwv1.QuotaPolicy_UNIT_MICROS {
		unit = aigw.UnitMicros
	}
	fm := aigw.FailClosed
	if pb.GetFailureMode() == aigwv1.FailureMode_FAIL_OPEN {
		fm = aigw.FailOpen
	}
	out := &aigw.QuotaPolicy{
		Name:                           pb.GetName(),
		Period:                         period,
		Timezone:                       tz,
		Unit:                           unit,
		Currency:                       pb.GetCurrency(),
		HardLimit:                      pb.GetHardLimit(),
		MaxReservation:                 pb.GetMaxReservation(),
		FailureMode:                    fm,
		EnforcementMode:                decodeEnforcementMode(pb.GetEnforcementMode()),
		AllowBoundedOverdraftOnFailure: pb.GetAllowBoundedOverdraftOnFailure(),
	}
	if pb.SoftLimit != nil {
		v := *pb.SoftLimit
		out.SoftLimit = &v
	}
	if pb.TotalOverdraftBudget != nil {
		v := *pb.TotalOverdraftBudget
		out.TotalOverdraftBudget = &v
	}
	return out, nil
}

func decodeRouteGroup(pb *aigwv1.RouteGroupConfig) (string, *routegroup.Group, error) {
	if pb == nil || pb.GetName() == "" {
		return "", nil, fmt.Errorf("route_group: name is required")
	}
	var g routegroup.Group
	if raw := pb.GetSpecJson(); raw != "" {
		if err := json.Unmarshal([]byte(raw), &g); err != nil {
			return "", nil, fmt.Errorf("route_group %q: invalid spec_json: %w", pb.GetName(), err)
		}
	}
	if g.ID == "" {
		g.ID = pb.GetId()
	}
	if g.TeamID == "" {
		g.TeamID = pb.GetTeamId()
	}
	if pb.GetVersion() > 0 {
		g.Version = pb.GetVersion()
	}
	if err := routegroup.ValidateGroup(&g); err != nil {
		return "", nil, fmt.Errorf("route_group %q: %w", pb.GetName(), err)
	}
	return pb.GetName(), &g, nil
}
