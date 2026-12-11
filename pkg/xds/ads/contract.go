// Package ads implements go-voy's SotW (State of the World) Aggregated
// Discovery Service client.
//
// Protocol summary (full contract in docs/M1_ADS_CLIENT_PLAN.md):
//
//	envoy.service.discovery.v3.AggregatedDiscoveryService/
//	  StreamAggregatedResources
//
// One bidirectional gRPC stream carries several resource types, one type_url
// per DiscoveryRequest/Response. Every response is the authoritative FULL SET
// of that type for this node: a resource missing from the set has been
// deleted. The client keeps one (version, nonce) state machine per type and
// obeys three rules that its tests pin down:
//
//  1. ACK only after the resource set has been applied successfully;
//  2. on NACK the reported version stays the last ACKed version;
//  3. on reconnect the nonce is dropped and the version is kept.
//
// The package has no business knowledge: decoding beyond the wire level and
// all semantic validation live behind the Applier interface, implemented by
// the coordinator in a later M1 stage. ads never imports router, upstream, hcm
// or aigw.
package ads

import (
	"go-voy/pkg/xds"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

// Subscription is the desired state of one type_url subscription.
type Subscription struct {
	// TypeURL identifies the resource type, e.g. xds.ClusterType.
	TypeURL xds.TypeURL

	// Names is the explicit resource subscription. Empty means wildcard
	// ("every resource of this type"), which is the SotW convention for
	// CDS/LDS and for all go-voy custom types. RDS fills this with the HCM
	// route_config_name; SDS fills it dynamically as references are
	// discovered in CDS/RDS payloads.
	Names []string

	// Required marks the subscription as a readiness gate: Client.Ready
	// stays false until every required type has applied its first response.
	Required bool
}

// MessageFactory returns an empty message for a known type URL, or nil when
// the type is not registered. The client uses it to decode
// google.protobuf.Any payloads and to read the resource name through proto
// reflection: xDS resources carry their name in a field called "name".
type MessageFactory func(typeURL xds.TypeURL) proto.Message

// Resource is one decoded resource from a DiscoveryResponse.
type Resource struct {
	// Name extracted via proto reflection. An empty name is a NACK: every
	// xDS root resource must be addressable by name.
	Name string

	// Raw is the original Any exactly as received, for admin/config_dump.
	// It must be redacted before display and must never be logged verbatim
	// once secrets (SDS) ride on the same stream.
	Raw *anypb.Any

	// Message is the decoded typed message produced by Factory. Never nil
	// when passed to Applier.
	Message proto.Message
}

// Applier installs decoded resource sets. It is implemented by the
// coordinator in a later M1 stage; the client has no business knowledge.
//
// SotW contract: resources is the authoritative FULL SET for this node and
// type. A resource absent from the set has been deleted; implementations
// must replace their per-type state, not merge into it.
//
// Error contract, which the client turns into protocol behavior:
//
//   - nil  -> the client sends an ACK with the response's version and nonce;
//   - error -> the client sends a NACK whose version_info stays at the last
//     ACKed version, and the ACTIVE CONFIGURATION MUST NOT CHANGE.
//     last-known-good stays in force.
//
// Apply is always called from one goroutine, in arrival order per type;
// implementations need no locking for their staging state.
type Applier interface {
	Apply(typeURL xds.TypeURL, version string, resources []Resource) error
}
