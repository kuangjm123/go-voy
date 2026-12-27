// Package ads implements go-voy's pure Delta Aggregated Discovery Service
// (ADS v3) client for the single aggregated Resource TypeURL
// (govoy.aigw.v1.Resource).
//
// Protocol contract:
//
//	envoy.service.discovery.v3.AggregatedDiscoveryService/
//	  DeltaAggregatedResources
//
// Client-to-server traffic consists exclusively of:
//  1. Initial connect request (Node identity + TypeURL + wildcard subscribe "*");
//  2. Reconnect request (same + initial_resource_versions map<key, xxhash64>);
//  3. Per-response ACK / structured JSON NACK-or-Warning carrying response_nonce.
package ads

import (
	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/xds"
)

// DeltaResource is one decoded fine-grained resource from a DeltaDiscoveryResponse.
type DeltaResource struct {
	Name     string
	Version  string
	Resource *aigwv1.Resource
}

// DeltaApplier applies one frame of incremental updates and removals to the
// data-plane Store.
//
// Error isolation contract:
//   - Valid items in the frame are applied atomically under a single WLock.
//   - Invalid items are skipped and returned as xds.Diagnostic{Key, Error}.
//   - Non-fatal advisories may be returned as xds.Diagnostic{Key, Warn};
//     warning-only diagnostics still mark the frame as Ready/ACKed.
//   - Keys with Error != "" are excluded from Client.knownResources so the
//     client never falsely claims to hold a rejected resource on reconnect.
type DeltaApplier interface {
	ApplyDelta(systemVersion string, updates []DeltaResource, removed []string) []xds.Diagnostic
}
