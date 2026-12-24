package decode

import (
	"fmt"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	listenerv3 "github.com/envoyproxy/go-control-plane/envoy/config/listener/v3"
	hcmv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/network/http_connection_manager/v3"
	tlsv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/transport_sockets/tls/v3"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"gopkg.in/yaml.v3"

	"go-voy/pkg/config"
)

// Listener decodes an envoy.config.listener.v3.Listener into config.Listener.
func Listener(msg proto.Message) (config.Listener, error) {
	l, ok := msg.(*listenerv3.Listener)
	if !ok || l == nil {
		return config.Listener{}, fmt.Errorf("lds: expected *listenerv3.Listener, got %T", msg)
	}
	if l.GetName() == "" {
		return config.Listener{}, fmt.Errorf("lds: listener name is required")
	}
	sa := l.GetAddress().GetSocketAddress()
	if sa == nil || sa.GetAddress() == "" {
		return config.Listener{}, fmt.Errorf("lds listener %q: socket_address is required", l.GetName())
	}
	port := sa.GetPortValue()
	if port == 0 || port > 65535 {
		return config.Listener{}, fmt.Errorf("lds listener %q: invalid port %d", l.GetName(), port)
	}
	addr := fmt.Sprintf("%s:%d", sa.GetAddress(), port)

	out := config.Listener{
		Name:    l.GetName(),
		Address: addr,
	}

	for i, fc := range l.GetFilterChains() {
		fcName := fc.GetName()
		if fcName == "" {
			fcName = fmt.Sprintf("%s-chain-%d", l.GetName(), i)
		}
		chain := config.FilterChain{
			Name: fcName,
		}
		if m := fc.GetFilterChainMatch(); m != nil {
			chain.Match = &config.FilterChainMatch{
				DestinationPort:      m.GetDestinationPort().GetValue(),
				ServerNames:          append([]string(nil), m.GetServerNames()...),
				TransportProtocol:    m.GetTransportProtocol(),
				ApplicationProtocols: append([]string(nil), m.GetApplicationProtocols()...),
			}
		}
		if ts := fc.GetTransportSocket(); ts != nil {
			tlsCfg, err := decodeDownstreamTLS(ts)
			if err != nil {
				return config.Listener{}, fmt.Errorf("lds listener %q chain %q: %w", l.GetName(), fcName, err)
			}
			chain.TLS = tlsCfg
			if out.TLS == nil {
				out.TLS = tlsCfg
			}
		}
		for _, f := range fc.GetFilters() {
			fcCfg, err := decodeNetworkFilter(f)
			if err != nil {
				return config.Listener{}, fmt.Errorf("lds listener %q chain %q filter %q: %w", l.GetName(), fcName, f.GetName(), err)
			}
			chain.Filters = append(chain.Filters, fcCfg)
		}
		out.FilterChains = append(out.FilterChains, chain)
	}
	return out, nil
}

func decodeDownstreamTLS(ts *corev3.TransportSocket) (*config.DownstreamTLSConfig, error) {
	tc, ok := ts.GetConfigType().(*corev3.TransportSocket_TypedConfig)
	if !ok || tc.TypedConfig == nil {
		return nil, fmt.Errorf("transport_socket typed_config is required")
	}
	var dtc tlsv3.DownstreamTlsContext
	if err := anypb.UnmarshalTo(tc.TypedConfig, &dtc, proto.UnmarshalOptions{}); err != nil {
		return nil, fmt.Errorf("decode DownstreamTlsContext: %w", err)
	}
	out := &config.DownstreamTLSConfig{
		Enabled:           true,
		RequireClientCert: dtc.GetRequireClientCertificate().GetValue(),
	}
	if common := dtc.GetCommonTlsContext(); common != nil {
		out.ALPNProtocols = append([]string(nil), common.GetAlpnProtocols()...)
		for _, sds := range common.GetTlsCertificateSdsSecretConfigs() {
			if sds.GetName() != "" {
				out.ServerCertificateSecret = sds.GetName()
				break
			}
		}
		if vc := common.GetValidationContextSdsSecretConfig(); vc != nil {
			out.ValidationContextSecret = vc.GetName()
		}
	}
	return out, nil
}

func decodeNetworkFilter(f *listenerv3.Filter) (config.FilterConfig, error) {
	out := config.FilterConfig{Name: f.GetName()}
	tc, ok := f.GetConfigType().(*listenerv3.Filter_TypedConfig)
	if !ok || tc.TypedConfig == nil {
		return out, nil
	}
	if f.GetName() == "envoy.filters.network.http_connection_manager" {
		var hcm hcmv3.HttpConnectionManager
		if err := anypb.UnmarshalTo(tc.TypedConfig, &hcm, proto.UnmarshalOptions{}); err != nil {
			return out, fmt.Errorf("decode HttpConnectionManager: %w", err)
		}
		cfgMap := map[string]any{
			"stat_prefix": hcm.GetStatPrefix(),
			"server_name": hcm.GetServerName(),
		}
		if rt := hcm.GetRequestTimeout(); rt != nil && rt.AsDuration() > 0 {
			cfgMap["request_timeout"] = rt.AsDuration().String()
		}
		if hdr := hcm.GetRequestHeadersTimeout(); hdr != nil && hdr.AsDuration() > 0 {
			cfgMap["header_read_timeout"] = hdr.AsDuration().String()
		}
		if common := hcm.GetCommonHttpProtocolOptions(); common != nil && common.GetIdleTimeout() != nil && common.GetIdleTimeout().AsDuration() > 0 {
			cfgMap["idle_timeout"] = common.GetIdleTimeout().AsDuration().String()
		}
		if rds := hcm.GetRds(); rds != nil {
			cfgMap["rds"] = map[string]any{
				"route_config_name": rds.GetRouteConfigName(),
				"ads":               true,
			}
		}
		var httpFilters []map[string]any
		for _, hf := range hcm.GetHttpFilters() {
			httpFilters = append(httpFilters, map[string]any{"name": hf.GetName()})
		}
		if len(httpFilters) > 0 {
			cfgMap["http_filters"] = httpFilters
		}
		var node yaml.Node
		if err := node.Encode(cfgMap); err != nil {
			return out, err
		}
		out.TypedConfig = node
	}
	return out, nil
}
