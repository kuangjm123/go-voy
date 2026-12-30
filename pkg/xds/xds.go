// Package xds defines the shared Delta xDS protocol contract used across the
// control plane (aigw-control-plane) and data plane (go-voy): the single
// aggregated Resource TypeURL, deterministic resource key helpers, structured
// JSON NACK/Warning diagnostics, and stateless xxHash64 content versioning.
package xds

import (
	"encoding/json"
	"fmt"
	"strings"
)

// TypeURL identifies an xDS resource type.
type TypeURL string

const (
	// ResourceType is the single aggregated Delta xDS TypeURL carrying all
	// fine-grained gateway resources via govoy.aigw.v1.Resource.oneof kind.
	ResourceType TypeURL = "type.googleapis.com/govoy.aigw.v1.Resource"
)

// Canonical resource key builders shared by control plane and data plane.
func SecretKey(name string) string         { return "secret/" + name }
func ClusterKey(name string) string        { return "cluster/" + name }
func EndpointKey(clusterName string) string { return "endpoint/" + clusterName }
func TeamKey(teamID string) string           { return ensurePrefix("team/", teamID) }
func PricingCatalogKey(name string) string { return ensurePrefix("pricing/", name) }
func TeamMemberKey(teamID, memberID string) string {
	return "tm/" + teamID + "/" + memberID
}
func RateLimitKey(name string) string { return ensurePrefix("ratelimit/", name) }
func QuotaKey(name string) string     { return ensurePrefix("quota/", name) }
func PoolKey(name string) string      { return ensurePrefix("pool/", name) }
func FallbackKey(name string) string  { return ensurePrefix("fallback/", name) }
func VirtualKeyKey(keyID string) string {
	return ensurePrefix("vk/", keyID)
}
func RouteGroupKey(teamID, id string) string {
	if teamID != "" {
		return "rg/" + teamID + "/" + id
	}
	return "rg/" + id
}
func RouteKey(routeConfigName, vhostName, routeName string) string {
	return fmt.Sprintf("route/%s/%s/%s", routeConfigName, vhostName, routeName)
}
func ListenerKey(name string) string { return "listener/" + name }

func ensurePrefix(prefix, name string) string {
	if strings.HasPrefix(name, prefix) {
		return name
	}
	return prefix + name
}

// Diagnostic represents a single per-resource error or warning reported from
// the data plane to the control plane inside DeltaDiscoveryRequest.error_detail.message.
type Diagnostic struct {
	Key   string `json:"key"`
	Error string `json:"error,omitempty"`
	Warn  string `json:"warn,omitempty"`
}

// MarshalDiagnostics serializes diagnostics as a compact JSON array for
// error_detail.message.
func MarshalDiagnostics(diags []Diagnostic) string {
	if len(diags) == 0 {
		return ""
	}
	b, err := json.Marshal(diags)
	if err != nil {
		return ""
	}
	return string(b)
}

// ParseDiagnostics decodes error_detail.message into structured diagnostics.
// If the message is plain text (legacy or transport-level error), it is wrapped
// as a single error entry with an empty key.
func ParseDiagnostics(msg string) []Diagnostic {
	msg = strings.TrimSpace(msg)
	if msg == "" {
		return nil
	}
	var diags []Diagnostic
	if err := json.Unmarshal([]byte(msg), &diags); err == nil && len(diags) > 0 {
		return diags
	}
	return []Diagnostic{{Error: msg}}
}

// HasDiagnosticErrors reports whether any entry carries a hard Error.
func HasDiagnosticErrors(diags []Diagnostic) bool {
	for _, d := range diags {
		if d.Error != "" {
			return true
		}
	}
	return false
}
