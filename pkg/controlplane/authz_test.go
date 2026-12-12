package controlplane

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"net/url"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/aigw"
	"go-voy/pkg/secret"
)

func peerCtxWithCert(uri string, dns string) context.Context {
	var uris []*url.URL
	if uri != "" {
		u, _ := url.Parse(uri)
		uris = append(uris, u)
	}
	var dnsNames []string
	if dns != "" {
		dnsNames = append(dnsNames, dns)
	}
	leaf := &x509.Certificate{
		Subject:  pkix.Name{CommonName: "govoy-node-01"},
		URIs:     uris,
		DNSNames: dnsNames,
	}
	return peer.NewContext(context.Background(), &peer.Peer{
		AuthInfo: credentials.TLSInfo{
			State: tls.ConnectionState{
				VerifiedChains: [][]*x509.Certificate{{leaf}},
			},
		},
	})
}

func TestNodeAuthorizerPeerAndRecordChecks(t *testing.T) {
	authz := NewNodeAuthorizer(true, []NodeGrant{{
		Peer:            "spiffe://cluster.local/ns/ai/sa/govoy-a",
		AllowedNodeIDs:  []string{"node-a"},
		AllowedTeams:    []string{"team-a"},
		AllowedClusters: []string{"openai-cluster"},
	}}, aigw.BaseURLPolicy{
		AllowedDomains:  []string{"api.openai.com"},
		BlockPrivateIPs: true,
	})

	// Missing TLS peer is denied.
	if _, err := authz.AuthorizePeer(context.Background()); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied without TLS peer, got %v", err)
	}

	// Unknown peer cert is denied.
	if _, err := authz.AuthorizePeer(peerCtxWithCert("spiffe://cluster.local/ns/ai/sa/rogue", "")); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for rogue peer, got %v", err)
	}

	// Authorized peer succeeds for matching node & team, rejects spoofed node/team.
	grant, err := authz.AuthorizePeer(peerCtxWithCert("spiffe://cluster.local/ns/ai/sa/govoy-a", ""))
	if err != nil {
		t.Fatalf("AuthorizePeer: %v", err)
	}
	if err := authz.AuthorizeRecord(grant, "node-a", "team-a"); err != nil {
		t.Fatalf("expected matching node/team allowed: %v", err)
	}
	if err := authz.AuthorizeRecord(grant, "node-spoof", "team-a"); err == nil {
		t.Fatal("expected spoofed node_id to be rejected")
	}
	if err := authz.AuthorizeRecord(grant, "node-a", "team-other"); err == nil {
		t.Fatal("expected unauthorized team_id to be rejected")
	}

	// Least-privilege snapshot filtering strips unauthorized teams, pools, and secrets.
	full := SnapshotResources{
		TeamMembers: []*aigwv1.TeamMemberConfig{
			{Name: "tm/team-a/u1", TeamId: "team-a", MemberId: "u1"},
			{Name: "tm/team-b/u2", TeamId: "team-b", MemberId: "u2"},
		},
		VirtualKeys: []*aigwv1.VirtualKeyConfig{
			{Name: "vk/vk_aaaaa", KeyId: "vk_aaaaa", TeamId: "team-a", Verifier: &aigwv1.VirtualKeyVerifier{SecretName: "hmac-a"}},
			{Name: "vk/vk_bbbbb", KeyId: "vk/vk_bbbbb", TeamId: "team-b", Verifier: &aigwv1.VirtualKeyVerifier{SecretName: "hmac-b"}},
		},
		Pools: []*aigwv1.ProviderPool{{
			Name: "pool/main",
			Targets: []*aigwv1.ProviderTarget{
				{Name: "t-a", Cluster: "openai-cluster", CredentialSecret: "key-a"},
				{Name: "t-b", Cluster: "anthropic-cluster", CredentialSecret: "key-b"},
			},
		}},
		Secrets: []secret.Entry{
			{Name: "hmac-a", Kind: secret.KindGeneric, Generic: []byte("sec-a")},
			{Name: "hmac-b", Kind: secret.KindGeneric, Generic: []byte("sec-b")},
			{Name: "key-a", Kind: secret.KindGeneric, Generic: []byte("api-a")},
			{Name: "key-b", Kind: secret.KindGeneric, Generic: []byte("api-b")},
		},
	}

	filtered, err := authz.FilterSnapshot([]string{"spiffe://cluster.local/ns/ai/sa/govoy-a"}, full)
	if err != nil {
		t.Fatalf("FilterSnapshot: %v", err)
	}
	if len(filtered.TeamMembers) != 1 || filtered.TeamMembers[0].GetTeamId() != "team-a" {
		t.Fatalf("unexpected filtered team members: %+v", filtered.TeamMembers)
	}
	if len(filtered.VirtualKeys) != 1 || filtered.VirtualKeys[0].GetKeyId() != "vk_aaaaa" {
		t.Fatalf("unexpected filtered virtual keys: %+v", filtered.VirtualKeys)
	}
	if len(filtered.Pools) != 1 || len(filtered.Pools[0].GetTargets()) != 1 || filtered.Pools[0].GetTargets()[0].GetCluster() != "openai-cluster" {
		t.Fatalf("unexpected filtered pools: %+v", filtered.Pools)
	}
	if len(filtered.Secrets) != 2 {
		t.Fatalf("expected 2 scoped secrets (hmac-a, key-a), got %d: %+v", len(filtered.Secrets), filtered.Secrets)
	}
}
