package controlplane

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/aigw"
	"go-voy/pkg/secret"
)

// PeerIdentityFromContext extracts verified mTLS client identities (URI SANs,
// DNS SANs, and Subject CN) from the gRPC peer context.
func PeerIdentityFromContext(ctx context.Context) ([]string, bool) {
	p, ok := peer.FromContext(ctx)
	if !ok || p.AuthInfo == nil {
		return nil, false
	}
	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(tlsInfo.State.VerifiedChains) == 0 || len(tlsInfo.State.VerifiedChains[0]) == 0 {
		return nil, false
	}
	leaf := tlsInfo.State.VerifiedChains[0][0]
	var out []string
	seen := make(map[string]struct{})
	add := func(id string) {
		id = strings.TrimSpace(id)
		if id == "" {
			return
		}
		if _, dup := seen[id]; dup {
			return
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	for _, u := range leaf.URIs {
		add(u.String())
	}
	for _, d := range leaf.DNSNames {
		add(d)
	}
	add(leaf.Subject.CommonName)
	return out, len(out) > 0
}

// NodeGrant binds an authenticated peer identity to the node IDs, teams, and
// clusters that peer is authorized to serve or report for.
type NodeGrant struct {
	Peer            string   `yaml:"peer"`
	AllowedNodeIDs  []string `yaml:"allowed_node_ids"`
	AllowedTeams    []string `yaml:"allowed_teams"`
	AllowedClusters []string `yaml:"allowed_clusters"`
}

// SnapshotResources holds control-plane xDS resources before per-node scoping.
type SnapshotResources struct {
	TeamMembers []*aigwv1.TeamMemberConfig
	VirtualKeys []*aigwv1.VirtualKeyConfig
	Pools       []*aigwv1.ProviderPool
	Secrets     []secret.Entry
}

// NodeAuthorizer enforces mTLS node identity authorization, least-privilege
// snapshot filtering, and provider base_url SSRF validation on the control plane.
type NodeAuthorizer struct {
	requireMTLS bool
	grants      map[string]NodeGrant
	baseURL     aigw.BaseURLPolicy
}

// NewNodeAuthorizer builds a NodeAuthorizer from grant and base_url rules.
func NewNodeAuthorizer(requireMTLS bool, grants []NodeGrant, baseURL aigw.BaseURLPolicy) *NodeAuthorizer {
	m := make(map[string]NodeGrant, len(grants))
	for _, g := range grants {
		key := strings.TrimSpace(g.Peer)
		if key == "" {
			continue
		}
		m[key] = g
	}
	return &NodeAuthorizer{
		requireMTLS: requireMTLS,
		grants:      m,
		baseURL:     baseURL,
	}
}

// ValidateProviderBaseURL enforces the control-plane SSRF allowlist policy.
func (a *NodeAuthorizer) ValidateProviderBaseURL(rawURL string) error {
	if a == nil {
		return nil
	}
	return a.baseURL.Validate(rawURL)
}

// AuthorizePeer verifies the calling gRPC peer's mTLS identity and resolves its
// matching NodeGrant when grants or requireMTLS are configured.
func (a *NodeAuthorizer) AuthorizePeer(ctx context.Context) (*NodeGrant, error) {
	if a == nil {
		return nil, nil
	}
	ids, verified := PeerIdentityFromContext(ctx)
	if a.requireMTLS && !verified {
		return nil, status.Error(codes.PermissionDenied, "verified mTLS client certificate is required")
	}
	if len(a.grants) == 0 {
		return nil, nil
	}
	if !verified {
		return nil, status.Error(codes.PermissionDenied, "verified mTLS client certificate is required for node authorization")
	}
	for _, id := range ids {
		if g, ok := a.grants[id]; ok {
			return &g, nil
		}
	}
	return nil, status.Errorf(codes.PermissionDenied, "peer identities %v have no matching node grant", ids)
}

// AuthorizeRecord checks that a single UsageReport or BillingEvent matches the
// caller's NodeGrant (preventing node_id or team_id spoofing).
func (a *NodeAuthorizer) AuthorizeRecord(grant *NodeGrant, nodeID, teamID string) error {
	if grant == nil {
		return nil
	}
	if len(grant.AllowedNodeIDs) > 0 {
		if nodeID == "" || !slices.Contains(grant.AllowedNodeIDs, nodeID) {
			return fmt.Errorf("unauthorized node_id %q", nodeID)
		}
	}
	if teamID != "" && len(grant.AllowedTeams) > 0 {
		if !slices.Contains(grant.AllowedTeams, teamID) {
			return fmt.Errorf("unauthorized team_id %q", teamID)
		}
	}
	return nil
}

// FilterSnapshot scopes TeamMembers, VirtualKeys, ProviderPools, and generic
// Secrets down to only what the authenticated node peer is authorized to host.
func (a *NodeAuthorizer) FilterSnapshot(peerIdentities []string, full SnapshotResources) (SnapshotResources, error) {
	if a == nil || len(a.grants) == 0 {
		return full, nil
	}
	var grant *NodeGrant
	for _, id := range peerIdentities {
		if g, ok := a.grants[id]; ok {
			cp := g
			grant = &cp
			break
		}
	}
	if grant == nil {
		return SnapshotResources{}, status.Errorf(codes.PermissionDenied, "peer identities %v have no matching node grant", peerIdentities)
	}

	var out SnapshotResources
	allowedSecrets := make(map[string]struct{})

	for _, tm := range full.TeamMembers {
		if tm == nil {
			continue
		}
		if len(grant.AllowedTeams) == 0 || slices.Contains(grant.AllowedTeams, tm.GetTeamId()) {
			out.TeamMembers = append(out.TeamMembers, tm)
		}
	}
	for _, vk := range full.VirtualKeys {
		if vk == nil {
			continue
		}
		if len(grant.AllowedTeams) == 0 || slices.Contains(grant.AllowedTeams, vk.GetTeamId()) {
			out.VirtualKeys = append(out.VirtualKeys, vk)
			if s := vk.GetVerifier().GetSecretName(); s != "" {
				allowedSecrets[s] = struct{}{}
			}
		}
	}
	for _, pool := range full.Pools {
		if pool == nil {
			continue
		}
		cloned := proto.Clone(pool).(*aigwv1.ProviderPool)
		if len(grant.AllowedClusters) > 0 {
			var kept []*aigwv1.ProviderTarget
			for _, t := range cloned.GetTargets() {
				if slices.Contains(grant.AllowedClusters, t.GetCluster()) {
					kept = append(kept, t)
				}
			}
			cloned.Targets = kept
		}
		if len(cloned.GetTargets()) == 0 {
			continue
		}
		out.Pools = append(out.Pools, cloned)
		for _, t := range cloned.GetTargets() {
			if s := t.GetCredentialSecret(); s != "" {
				allowedSecrets[s] = struct{}{}
			}
		}
	}
	for _, sec := range full.Secrets {
		if sec.Kind != secret.KindGeneric {
			out.Secrets = append(out.Secrets, sec)
			continue
		}
		if _, ok := allowedSecrets[sec.Name]; ok {
			out.Secrets = append(out.Secrets, sec)
		}
	}
	return out, nil
}
