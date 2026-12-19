package decode

import (
	"testing"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	listenerv3 "github.com/envoyproxy/go-control-plane/envoy/config/listener/v3"
	hcmv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/network/http_connection_manager/v3"
	tlsv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/transport_sockets/tls/v3"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestDecodeListenerWithMatchAndTLS(t *testing.T) {
	hcmAny, _ := anypb.New(&hcmv3.HttpConnectionManager{
		StatPrefix: "ai_https",
		ServerName: "go-voy",
		RouteSpecifier: &hcmv3.HttpConnectionManager_Rds{
			Rds: &hcmv3.Rds{RouteConfigName: "ai_routes"},
		},
		HttpFilters: []*hcmv3.HttpFilter{
			{Name: "go_voy.filters.http.aigw"},
			{Name: "envoy.filters.http.router"},
		},
	})
	tlsAny, _ := anypb.New(&tlsv3.DownstreamTlsContext{
		RequireClientCertificate: wrapperspb.Bool(true),
		CommonTlsContext: &tlsv3.CommonTlsContext{
			AlpnProtocols: []string{"h2", "http/1.1"},
			TlsCertificateSdsSecretConfigs: []*tlsv3.SdsSecretConfig{
				{Name: "sds/gateway-cert"},
			},
			ValidationContextType: &tlsv3.CommonTlsContext_ValidationContextSdsSecretConfig{
				ValidationContextSdsSecretConfig: &tlsv3.SdsSecretConfig{Name: "sds/client-ca"},
			},
		},
	})

	pb := &listenerv3.Listener{
		Name: "ai_ingress_https",
		Address: &corev3.Address{
			Address: &corev3.Address_SocketAddress{
				SocketAddress: &corev3.SocketAddress{
					Address:       "0.0.0.0",
					PortSpecifier: &corev3.SocketAddress_PortValue{PortValue: 10443},
				},
			},
		},
		FilterChains: []*listenerv3.FilterChain{{
			Name: "sni-ai",
			FilterChainMatch: &listenerv3.FilterChainMatch{
				ServerNames:          []string{"ai.example.com"},
				ApplicationProtocols: []string{"h2"},
				TransportProtocol:    "tls",
			},
			TransportSocket: &corev3.TransportSocket{
				Name:       "envoy.transport_sockets.tls",
				ConfigType: &corev3.TransportSocket_TypedConfig{TypedConfig: tlsAny},
			},
			Filters: []*listenerv3.Filter{{
				Name:       "envoy.filters.network.http_connection_manager",
				ConfigType: &listenerv3.Filter_TypedConfig{TypedConfig: hcmAny},
			}},
		}},
	}

	got, err := Listener(pb)
	if err != nil {
		t.Fatalf("decode.Listener: %v", err)
	}
	if got.Address != "0.0.0.0:10443" || got.TLS == nil || got.TLS.ServerCertificateSecret != "sds/gateway-cert" {
		t.Fatalf("unexpected decoded listener: %+v", got)
	}
	if len(got.FilterChains) != 1 || got.FilterChains[0].Match == nil || got.FilterChains[0].Match.ServerNames[0] != "ai.example.com" {
		t.Fatalf("unexpected filter chain match: %+v", got.FilterChains)
	}
}
