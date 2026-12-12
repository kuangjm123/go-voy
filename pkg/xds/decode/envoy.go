// Package decode translates Envoy v3 xDS protobuf messages directly into
// go-voy's internal config DTOs without round-tripping through YAML.
package decode

import (
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"

	clusterv3 "github.com/envoyproxy/go-control-plane/envoy/config/cluster/v3"
	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	endpointv3 "github.com/envoyproxy/go-control-plane/envoy/config/endpoint/v3"
	routev3 "github.com/envoyproxy/go-control-plane/envoy/config/route/v3"
	tlsv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/transport_sockets/tls/v3"
	matcherv3 "github.com/envoyproxy/go-control-plane/envoy/type/matcher/v3"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/config"
)

// Cluster decodes an envoy.config.cluster.v3.Cluster into config.Cluster.
func Cluster(msg proto.Message) (config.Cluster, error) {
	c, ok := msg.(*clusterv3.Cluster)
	if !ok || c == nil {
		return config.Cluster{}, fmt.Errorf("cds: expected *clusterv3.Cluster, got %T", msg)
	}
	if c.GetName() == "" {
		return config.Cluster{}, fmt.Errorf("cds: cluster name is required")
	}

	clusterType, err := decodeClusterType(c)
	if err != nil {
		return config.Cluster{}, fmt.Errorf("cds cluster %q: %w", c.GetName(), err)
	}
	lbPolicy, err := decodeLBPolicy(c.GetLbPolicy())
	if err != nil {
		return config.Cluster{}, fmt.Errorf("cds cluster %q: %w", c.GetName(), err)
	}
	connectTimeout, err := decodeDuration(c.GetConnectTimeout(), time.Second, "connect_timeout")
	if err != nil {
		return config.Cluster{}, fmt.Errorf("cds cluster %q: %w", c.GetName(), err)
	}

	var (
		la      config.LoadAssignment
		edsName string
	)
	if clusterType == "EDS" {
		edsName = c.GetEdsClusterConfig().GetServiceName()
		if edsName == "" {
			edsName = c.GetName()
		}
		if c.GetLoadAssignment() != nil {
			la, err = decodeLoadAssignmentInternal(edsName, c.GetLoadAssignment(), true)
			if err != nil {
				return config.Cluster{}, fmt.Errorf("cds cluster %q: %w", c.GetName(), err)
			}
		} else {
			la = config.LoadAssignment{ClusterName: edsName}
		}
	} else {
		la, err = decodeLoadAssignmentInternal(c.GetName(), c.GetLoadAssignment(), false)
		if err != nil {
			return config.Cluster{}, fmt.Errorf("cds cluster %q: %w", c.GetName(), err)
		}
	}

	healthChecks := make([]config.HealthCheck, 0, len(c.GetHealthChecks()))
	for i, hc := range c.GetHealthChecks() {
		decoded, err := decodeHealthCheck(hc)
		if err != nil {
			return config.Cluster{}, fmt.Errorf("cds cluster %q health_checks[%d]: %w", c.GetName(), i, err)
		}
		healthChecks = append(healthChecks, decoded)
	}

	maxConns := 1024
	if cb := c.GetCircuitBreakers(); cb != nil {
		for _, th := range cb.GetThresholds() {
			if th.GetMaxConnections() != nil {
				if v := int(th.GetMaxConnections().GetValue()); v > 0 {
					maxConns = v
				}
				break
			}
		}
	}

	tlsCfg, err := decodeTransportSocket(c.GetTransportSocket())
	if err != nil {
		return config.Cluster{}, fmt.Errorf("cds cluster %q: %w", c.GetName(), err)
	}

	providerMeta, err := decodeProviderClusterMeta(c.GetMetadata())
	if err != nil {
		return config.Cluster{}, fmt.Errorf("cds cluster %q: %w", c.GetName(), err)
	}
	if providerMeta != nil {
		u, err := url.Parse(providerMeta.BaseURL)
		if err != nil {
			return config.Cluster{}, fmt.Errorf("cds cluster %q: base_url: %w", c.GetName(), err)
		}
		if tlsCfg == nil {
			tlsCfg = &config.UpstreamTLSConfig{
				Enabled:        true,
				UseSystemRoots: true,
				SNI:            u.Hostname(),
			}
		} else if tlsCfg.SNI == "" {
			tlsCfg.SNI = u.Hostname()
		}
	}

	return config.Cluster{
		Name:                     c.GetName(),
		Type:                     clusterType,
		EDSServiceName:           edsName,
		LBPolicy:                 lbPolicy,
		ConnectTimeout:           config.Duration(connectTimeout),
		LoadAssignment:           la,
		HealthChecks:             healthChecks,
		MaxRequestsPerConnection: int(c.GetMaxRequestsPerConnection().GetValue()),
		MaxConnections:           maxConns,
		IdleTimeout:              config.Duration(60 * time.Second),
		TLS:                      tlsCfg,
		Provider:                 providerMeta,
	}, nil
}

func decodeTransportSocket(ts *corev3.TransportSocket) (*config.UpstreamTLSConfig, error) {
	if ts == nil {
		return nil, nil
	}
	if ts.GetName() != "" && ts.GetName() != "envoy.transport_sockets.tls" {
		return nil, fmt.Errorf("unsupported transport_socket %q", ts.GetName())
	}
	tc, ok := ts.GetConfigType().(*corev3.TransportSocket_TypedConfig)
	if !ok || tc.TypedConfig == nil {
		return nil, fmt.Errorf("transport_socket typed_config is required")
	}
	var utc tlsv3.UpstreamTlsContext
	if err := anypb.UnmarshalTo(tc.TypedConfig, &utc, proto.UnmarshalOptions{}); err != nil {
		return nil, fmt.Errorf("decode UpstreamTlsContext: %w", err)
	}
	out := &config.UpstreamTLSConfig{
		Enabled:        true,
		SNI:            utc.GetSni(),
		UseSystemRoots: true,
	}
	if common := utc.GetCommonTlsContext(); common != nil {
		certs := common.GetTlsCertificateSdsSecretConfigs()
		if len(certs) > 1 {
			return nil, fmt.Errorf("at most one tls_certificate_sds_secret_config is supported")
		}
		if len(certs) == 1 {
			if certs[0].GetName() == "" {
				return nil, fmt.Errorf("tls_certificate_sds_secret_config.name is required")
			}
			out.ClientCertificateSecret = certs[0].GetName()
		}
		switch vc := common.GetValidationContextType().(type) {
		case *tlsv3.CommonTlsContext_ValidationContextSdsSecretConfig:
			if vc.ValidationContextSdsSecretConfig != nil && vc.ValidationContextSdsSecretConfig.GetName() != "" {
				out.ValidationContextSecret = vc.ValidationContextSdsSecretConfig.GetName()
				out.UseSystemRoots = false
			}
		case *tlsv3.CommonTlsContext_CombinedValidationContext:
			if vc.CombinedValidationContext != nil && vc.CombinedValidationContext.GetValidationContextSdsSecretConfig() != nil {
				name := vc.CombinedValidationContext.GetValidationContextSdsSecretConfig().GetName()
				if name != "" {
					out.ValidationContextSecret = name
					out.UseSystemRoots = false
				}
			}
		case nil:
		default:
			return nil, fmt.Errorf("unsupported validation_context_type %T", vc)
		}
	}
	return out, nil
}

func decodeProviderClusterMeta(md *corev3.Metadata) (*config.ProviderClusterMeta, error) {
	if md == nil {
		return nil, nil
	}
	st, ok := md.GetFilterMetadata()["go_voy.aigw"]
	if !ok || st == nil {
		return nil, nil
	}
	return ProviderClusterStruct(st)
}

// ProviderClusterStruct decodes and validates the go_voy.aigw structpb payload
// attached to CDS Cluster.metadata.filter_metadata["go_voy.aigw"].
func ProviderClusterStruct(st *structpb.Struct) (*config.ProviderClusterMeta, error) {
	raw, err := st.MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("marshal go_voy.aigw metadata: %w", err)
	}
	var pb aigwv1.ProviderClusterConfig
	if err := protojson.Unmarshal(raw, &pb); err != nil {
		return nil, fmt.Errorf("decode ProviderClusterConfig: %w", err)
	}
	if err := aigwv1.ValidateProviderClusterConfig(&pb); err != nil {
		return nil, err
	}
	return &config.ProviderClusterMeta{
		Provider:          pb.GetProvider(),
		BaseURL:           pb.GetBaseUrl(),
		APIStyle:          pb.GetApiStyle().String(),
		SupportsStreaming: pb.GetSupportsStreaming(),
	}, nil
}

func decodeClusterType(c *clusterv3.Cluster) (string, error) {
	switch dt := c.GetClusterDiscoveryType().(type) {
	case *clusterv3.Cluster_Type:
		switch dt.Type {
		case clusterv3.Cluster_STATIC:
			return "STATIC", nil
		case clusterv3.Cluster_STRICT_DNS:
			return "STRICT_DNS", nil
		case clusterv3.Cluster_EDS:
			return "EDS", nil
		default:
			return "", fmt.Errorf("unsupported cluster type %s", dt.Type)
		}
	case nil:
		return "STATIC", nil
	default:
		return "", fmt.Errorf("unsupported custom cluster_type %T", dt)
	}
}

func decodeLBPolicy(p clusterv3.Cluster_LbPolicy) (string, error) {
	switch p {
	case clusterv3.Cluster_ROUND_ROBIN:
		return "ROUND_ROBIN", nil
	case clusterv3.Cluster_LEAST_REQUEST:
		return "LEAST_REQUEST", nil
	case clusterv3.Cluster_RANDOM:
		return "RANDOM", nil
	default:
		return "", fmt.Errorf("unsupported lb_policy %s", p)
	}
}

// LoadAssignment decodes an envoy.config.endpoint.v3.ClusterLoadAssignment
// delivered via EDS into config.LoadAssignment.
func LoadAssignment(msg proto.Message) (config.LoadAssignment, error) {
	la, ok := msg.(*endpointv3.ClusterLoadAssignment)
	if !ok || la == nil {
		return config.LoadAssignment{}, fmt.Errorf("eds: expected *endpointv3.ClusterLoadAssignment, got %T", msg)
	}
	if la.GetClusterName() == "" {
		return config.LoadAssignment{}, fmt.Errorf("eds: cluster_name is required")
	}
	return decodeLoadAssignmentInternal(la.GetClusterName(), la, true)
}

func decodeLoadAssignmentInternal(clusterName string, la *endpointv3.ClusterLoadAssignment, allowEmpty bool) (config.LoadAssignment, error) {
	if la == nil {
		return config.LoadAssignment{}, fmt.Errorf("load_assignment is required")
	}
	if la.GetClusterName() != "" && la.GetClusterName() != clusterName {
		return config.LoadAssignment{}, fmt.Errorf("load_assignment.cluster_name %q does not match %q", la.GetClusterName(), clusterName)
	}

	out := config.LoadAssignment{
		ClusterName: clusterName,
		Endpoints:   make([]config.LocalityEndpoints, 0, len(la.GetEndpoints())),
	}
	endpointCount := 0
	for i, loc := range la.GetEndpoints() {
		le := config.LocalityEndpoints{
			LBEndpoints: make([]config.LBEndpoint, 0, len(loc.GetLbEndpoints())),
		}
		if l := loc.GetLocality(); l != nil {
			le.Locality = config.Locality{
				Region:  l.GetRegion(),
				Zone:    l.GetZone(),
				SubZone: l.GetSubZone(),
			}
		}
		for j, ep := range loc.GetLbEndpoints() {
			decoded, err := decodeLBEndpoint(ep)
			if err != nil {
				return config.LoadAssignment{}, fmt.Errorf("endpoints[%d].lb_endpoints[%d]: %w", i, j, err)
			}
			le.LBEndpoints = append(le.LBEndpoints, decoded)
			endpointCount++
		}
		if len(le.LBEndpoints) > 0 {
			out.Endpoints = append(out.Endpoints, le)
		}
	}
	if !allowEmpty && endpointCount == 0 {
		return config.LoadAssignment{}, fmt.Errorf("at least one endpoint is required")
	}
	return out, nil
}

func decodeLBEndpoint(ep *endpointv3.LbEndpoint) (config.LBEndpoint, error) {
	if ep == nil {
		return config.LBEndpoint{}, fmt.Errorf("nil lb_endpoint")
	}
	endp, ok := ep.GetHostIdentifier().(*endpointv3.LbEndpoint_Endpoint)
	if !ok || endp.Endpoint == nil || endp.Endpoint.GetAddress() == nil {
		return config.LBEndpoint{}, fmt.Errorf("endpoint socket address is required")
	}
	sa, ok := endp.Endpoint.GetAddress().GetAddress().(*corev3.Address_SocketAddress)
	if !ok || sa.SocketAddress == nil {
		return config.LBEndpoint{}, fmt.Errorf("only socket_address is supported")
	}
	if sa.SocketAddress.GetAddress() == "" {
		return config.LBEndpoint{}, fmt.Errorf("socket_address.address is required")
	}
	pv, ok := sa.SocketAddress.GetPortSpecifier().(*corev3.SocketAddress_PortValue)
	if !ok || pv.PortValue == 0 || pv.PortValue > 65535 {
		return config.LBEndpoint{}, fmt.Errorf("socket_address.port_value must be in 1..65535")
	}

	var meta map[string]string
	if md := ep.GetMetadata(); md != nil {
		for ns, st := range md.GetFilterMetadata() {
			if st == nil {
				continue
			}
			for k, v := range st.GetFields() {
				if str := v.GetStringValue(); str != "" {
					if meta == nil {
						meta = make(map[string]string)
					}
					meta[ns+"."+k] = str
				}
			}
		}
	}

	return config.LBEndpoint{
		Endpoint: config.Endpoint{
			Address: config.Address{
				SocketAddress: config.SocketAddress{
					Address:   sa.SocketAddress.GetAddress(),
					PortValue: pv.PortValue,
				},
			},
		},
		Weight:   ep.GetLoadBalancingWeight().GetValue(),
		Metadata: meta,
	}, nil
}

func decodeHealthCheck(hc *corev3.HealthCheck) (config.HealthCheck, error) {
	if hc == nil {
		return config.HealthCheck{}, fmt.Errorf("nil health check")
	}
	timeout, err := decodeDuration(hc.GetTimeout(), time.Second, "timeout")
	if err != nil {
		return config.HealthCheck{}, err
	}
	interval, err := decodeDuration(hc.GetInterval(), 5*time.Second, "interval")
	if err != nil {
		return config.HealthCheck{}, err
	}
	unhealthy := uint32(3)
	if hc.GetUnhealthyThreshold() != nil && hc.GetUnhealthyThreshold().GetValue() > 0 {
		unhealthy = hc.GetUnhealthyThreshold().GetValue()
	}
	healthy := uint32(2)
	if hc.GetHealthyThreshold() != nil && hc.GetHealthyThreshold().GetValue() > 0 {
		healthy = hc.GetHealthyThreshold().GetValue()
	}

	out := config.HealthCheck{
		Timeout:            config.Duration(timeout),
		Interval:           config.Duration(interval),
		UnhealthyThreshold: unhealthy,
		HealthyThreshold:   healthy,
	}

	switch checker := hc.GetHealthChecker().(type) {
	case *corev3.HealthCheck_HttpHealthCheck_:
		if checker.HttpHealthCheck == nil {
			return config.HealthCheck{}, fmt.Errorf("empty http_health_check")
		}
		path := checker.HttpHealthCheck.GetPath()
		if path == "" {
			path = "/"
		}
		out.HTTPHealthCheck = &config.HTTPHealthCheck{
			Path: path,
			Host: checker.HttpHealthCheck.GetHost(),
		}
	case *corev3.HealthCheck_TcpHealthCheck_:
		out.TCPHealthCheck = &config.TCPHealthCheck{}
	default:
		return config.HealthCheck{}, fmt.Errorf("unsupported health_checker %T", checker)
	}
	return out, nil
}

// RouteConfig decodes an envoy.config.route.v3.RouteConfiguration into
// *config.RouteConfig.
func RouteConfig(msg proto.Message) (*config.RouteConfig, error) {
	rc, ok := msg.(*routev3.RouteConfiguration)
	if !ok || rc == nil {
		return nil, fmt.Errorf("rds: expected *routev3.RouteConfiguration, got %T", msg)
	}
	if rc.GetName() == "" {
		return nil, fmt.Errorf("rds: route_configuration name is required")
	}

	out := &config.RouteConfig{
		Name:         rc.GetName(),
		VirtualHosts: make([]config.VirtualHost, 0, len(rc.GetVirtualHosts())),
	}
	for i, vh := range rc.GetVirtualHosts() {
		if len(vh.GetDomains()) == 0 {
			return nil, fmt.Errorf("rds %q virtual_hosts[%d]: domains is required", rc.GetName(), i)
		}
		decodedVH := config.VirtualHost{
			Name:    vh.GetName(),
			Domains: append([]string(nil), vh.GetDomains()...),
			Routes:  make([]config.Route, 0, len(vh.GetRoutes())),
		}
		for j, r := range vh.GetRoutes() {
			decodedRoute, err := decodeRoute(r)
			if err != nil {
				return nil, fmt.Errorf("rds %q virtual_hosts[%d].routes[%d]: %w", rc.GetName(), i, j, err)
			}
			decodedVH.Routes = append(decodedVH.Routes, decodedRoute)
		}
		out.VirtualHosts = append(out.VirtualHosts, decodedVH)
	}
	return out, nil
}

func decodeRoute(r *routev3.Route) (config.Route, error) {
	if r == nil {
		return config.Route{}, fmt.Errorf("nil route")
	}
	match, err := decodeRouteMatch(r.GetMatch())
	if err != nil {
		return config.Route{}, fmt.Errorf("match: %w", err)
	}
	actionWrap, ok := r.GetAction().(*routev3.Route_Route)
	if !ok || actionWrap.Route == nil {
		return config.Route{}, fmt.Errorf("only route action is supported (got %T)", r.GetAction())
	}
	var aiCfg *config.AIRouteConfig
	if raw, ok := r.GetTypedPerFilterConfig()["go_voy.filters.http.aigw"]; ok && raw != nil {
		aiCfg, err = AiRouteConfigAny(raw)
		if err != nil {
			return config.Route{}, fmt.Errorf("typed_per_filter_config[go_voy.filters.http.aigw]: %w", err)
		}
	}
	action, err := decodeRouteAction(actionWrap.Route, r, aiCfg)
	if err != nil {
		return config.Route{}, fmt.Errorf("route: %w", err)
	}
	return config.Route{
		Name:  r.GetName(),
		Match: match,
		Route: action,
	}, nil
}

func decodeRouteMatch(m *routev3.RouteMatch) (config.RouteMatch, error) {
	if m == nil {
		return config.RouteMatch{}, fmt.Errorf("route match is required")
	}
	var out config.RouteMatch
	switch ps := m.GetPathSpecifier().(type) {
	case *routev3.RouteMatch_Prefix:
		out.Prefix = ps.Prefix
	case *routev3.RouteMatch_Path:
		out.Path = ps.Path
	case *routev3.RouteMatch_SafeRegex:
		if ps.SafeRegex == nil || ps.SafeRegex.GetRegex() == "" {
			return config.RouteMatch{}, fmt.Errorf("safe_regex.regex is required")
		}
		if _, err := regexp.Compile(ps.SafeRegex.GetRegex()); err != nil {
			return config.RouteMatch{}, fmt.Errorf("invalid safe_regex %q: %w", ps.SafeRegex.GetRegex(), err)
		}
		out.Regex = ps.SafeRegex.GetRegex()
	default:
		return config.RouteMatch{}, fmt.Errorf("unsupported path_specifier %T", ps)
	}

	for i, hm := range m.GetHeaders() {
		decoded, err := decodeHeaderMatcher(hm)
		if err != nil {
			return config.RouteMatch{}, fmt.Errorf("headers[%d]: %w", i, err)
		}
		out.Headers = append(out.Headers, decoded)
	}
	return out, nil
}

func decodeHeaderMatcher(hm *routev3.HeaderMatcher) (config.HeaderMatcher, error) {
	if hm == nil || hm.GetName() == "" {
		return config.HeaderMatcher{}, fmt.Errorf("header name is required")
	}
	if hm.GetInvertMatch() {
		return config.HeaderMatcher{}, fmt.Errorf("invert_match is not supported")
	}
	out := config.HeaderMatcher{Name: hm.GetName()}
	switch spec := hm.GetHeaderMatchSpecifier().(type) {
	case *routev3.HeaderMatcher_ExactMatch:
		out.ExactMatch = spec.ExactMatch
	case *routev3.HeaderMatcher_PrefixMatch:
		out.PrefixMatch = spec.PrefixMatch
	case *routev3.HeaderMatcher_SuffixMatch:
		out.SuffixMatch = spec.SuffixMatch
	case *routev3.HeaderMatcher_SafeRegexMatch:
		if spec.SafeRegexMatch == nil || spec.SafeRegexMatch.GetRegex() == "" {
			return config.HeaderMatcher{}, fmt.Errorf("safe_regex_match.regex is required")
		}
		if _, err := regexp.Compile(spec.SafeRegexMatch.GetRegex()); err != nil {
			return config.HeaderMatcher{}, fmt.Errorf("invalid header regex %q: %w", spec.SafeRegexMatch.GetRegex(), err)
		}
		out.RegexMatch = spec.SafeRegexMatch.GetRegex()
	case *routev3.HeaderMatcher_PresentMatch:
		v := spec.PresentMatch
		out.PresentMatch = &v
	case *routev3.HeaderMatcher_StringMatch:
		if err := decodeStringMatcher(spec.StringMatch, &out); err != nil {
			return config.HeaderMatcher{}, err
		}
	case nil:
		v := true
		out.PresentMatch = &v
	default:
		return config.HeaderMatcher{}, fmt.Errorf("unsupported header match specifier %T", spec)
	}
	return out, nil
}

func decodeStringMatcher(sm *matcherv3.StringMatcher, out *config.HeaderMatcher) error {
	if sm == nil {
		return fmt.Errorf("nil string_match")
	}
	switch mp := sm.GetMatchPattern().(type) {
	case *matcherv3.StringMatcher_Exact:
		out.ExactMatch = mp.Exact
	case *matcherv3.StringMatcher_Prefix:
		out.PrefixMatch = mp.Prefix
	case *matcherv3.StringMatcher_Suffix:
		out.SuffixMatch = mp.Suffix
	case *matcherv3.StringMatcher_SafeRegex:
		if mp.SafeRegex == nil || mp.SafeRegex.GetRegex() == "" {
			return fmt.Errorf("string_match.safe_regex.regex is required")
		}
		if _, err := regexp.Compile(mp.SafeRegex.GetRegex()); err != nil {
			return fmt.Errorf("invalid string_match regex %q: %w", mp.SafeRegex.GetRegex(), err)
		}
		out.RegexMatch = mp.SafeRegex.GetRegex()
	default:
		return fmt.Errorf("unsupported string_match pattern %T", mp)
	}
	return nil
}

func decodeRouteAction(ra *routev3.RouteAction, parent *routev3.Route, aiCfg *config.AIRouteConfig) (config.RouteAction, error) {
	var clusterName string
	switch cs := ra.GetClusterSpecifier().(type) {
	case *routev3.RouteAction_Cluster:
		clusterName = cs.Cluster
	case nil:
		if aiCfg == nil {
			return config.RouteAction{}, fmt.Errorf("cluster is required (got <nil>)")
		}
	default:
		return config.RouteAction{}, fmt.Errorf("cluster is required (got %T)", ra.GetClusterSpecifier())
	}
	if clusterName == "" && aiCfg == nil {
		return config.RouteAction{}, fmt.Errorf("cluster is required")
	}
	timeout, err := decodeDuration(ra.GetTimeout(), 0, "timeout")
	if err != nil {
		return config.RouteAction{}, err
	}
	retry, err := decodeRetryPolicy(ra.GetRetryPolicy())
	if err != nil {
		return config.RouteAction{}, err
	}

	var hostRewrite string
	switch hr := ra.GetHostRewriteSpecifier().(type) {
	case nil:
	case *routev3.RouteAction_HostRewriteLiteral:
		hostRewrite = hr.HostRewriteLiteral
	default:
		return config.RouteAction{}, fmt.Errorf("unsupported host_rewrite specifier %T", hr)
	}

	reqAdd, err := decodeHeaderValueOptions(parent.GetRequestHeadersToAdd())
	if err != nil {
		return config.RouteAction{}, fmt.Errorf("request_headers_to_add: %w", err)
	}
	respAdd, err := decodeHeaderValueOptions(parent.GetResponseHeadersToAdd())
	if err != nil {
		return config.RouteAction{}, fmt.Errorf("response_headers_to_add: %w", err)
	}

	return config.RouteAction{
		Cluster:                 clusterName,
		Timeout:                 config.Duration(timeout),
		RetryPolicy:             retry,
		AI:                      aiCfg,
		PrefixRewrite:           ra.GetPrefixRewrite(),
		HostRewrite:             hostRewrite,
		RequestHeadersToAdd:     reqAdd,
		RequestHeadersToRemove:  append([]string(nil), parent.GetRequestHeadersToRemove()...),
		ResponseHeadersToAdd:    respAdd,
		ResponseHeadersToRemove: append([]string(nil), parent.GetResponseHeadersToRemove()...),
	}, nil
}

func decodeRetryPolicy(rp *routev3.RetryPolicy) (*config.RetryPolicy, error) {
	if rp == nil {
		return nil, nil
	}
	if err := validateRetryOn(rp.GetRetryOn()); err != nil {
		return nil, err
	}
	perTry, err := decodeDuration(rp.GetPerTryTimeout(), 0, "per_try_timeout")
	if err != nil {
		return nil, err
	}
	numRetries := uint32(1)
	if rp.GetNumRetries() != nil {
		numRetries = rp.GetNumRetries().GetValue()
	}
	return &config.RetryPolicy{
		RetryOn:       rp.GetRetryOn(),
		NumRetries:    numRetries,
		PerTryTimeout: config.Duration(perTry),
	}, nil
}

func validateRetryOn(value string) error {
	if value == "" {
		return nil
	}
	for _, token := range strings.Split(value, ",") {
		switch strings.TrimSpace(token) {
		case "connect-failure", "refused-stream", "reset", "5xx", "retriable-status-codes":
		default:
			return fmt.Errorf("unsupported retry_on token %q", strings.TrimSpace(token))
		}
	}
	return nil
}

func decodeHeaderValueOptions(opts []*corev3.HeaderValueOption) (map[string]string, error) {
	if len(opts) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(opts))
	for i, opt := range opts {
		if opt == nil || opt.GetHeader() == nil || opt.GetHeader().GetKey() == "" {
			return nil, fmt.Errorf("[%d]: header key is required", i)
		}
		out[opt.GetHeader().GetKey()] = opt.GetHeader().GetValue()
	}
	return out, nil
}

func decodeDuration(d *durationpb.Duration, def time.Duration, field string) (time.Duration, error) {
	if d == nil {
		return def, nil
	}
	v := d.AsDuration()
	if v < 0 {
		return 0, fmt.Errorf("%s must be >= 0", field)
	}
	return v, nil
}
