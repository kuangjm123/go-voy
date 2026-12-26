// Package xds defines the shared xDS TypeURL identifiers used across the ADS
// client, decoders, and resource coordinator. It intentionally contains no gRPC
// dependency so lightweight packages can reference resource types directly.
//
// Runtime ADS transport and state live in pkg/xds/ads; proto decoding lives in
// pkg/xds/decode; dependency staging and warming live in pkg/xds/coordinator.
package xds

// TypeURL identifies an xDS resource type.
type TypeURL string

const (
	ListenerType        TypeURL = "type.googleapis.com/envoy.config.listener.v3.Listener"
	ClusterType         TypeURL = "type.googleapis.com/envoy.config.cluster.v3.Cluster"
	RouteType           TypeURL = "type.googleapis.com/envoy.config.route.v3.RouteConfiguration"
	EndpointType        TypeURL = "type.googleapis.com/envoy.config.endpoint.v3.ClusterLoadAssignment"
	SecretType          TypeURL = "type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.Secret"
	TeamMemberType      TypeURL = "type.googleapis.com/govoy.aigw.v1.TeamMemberConfig"
	VirtualKeyType      TypeURL = "type.googleapis.com/govoy.aigw.v1.VirtualKeyConfig"
	ProviderPoolType    TypeURL = "type.googleapis.com/govoy.aigw.v1.ProviderPool"
	FallbackPolicyType  TypeURL = "type.googleapis.com/govoy.aigw.v1.FallbackPolicy"
	RateLimitPolicyType TypeURL = "type.googleapis.com/govoy.aigw.v1.RateLimitPolicy"
	QuotaPolicyType     TypeURL = "type.googleapis.com/govoy.aigw.v1.QuotaPolicy"
	RouteGroupType      TypeURL = "type.googleapis.com/govoy.aigw.v1.RouteGroupConfig"
)
