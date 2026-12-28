package aigw

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"go-voy/pkg/cowmap"
	"go-voy/pkg/secret"
)

func computeHMAC(key []byte, token string) []byte {
	m := hmac.New(sha256.New, key)
	_, _ = m.Write([]byte(token))
	return m.Sum(nil)
}

func TestVirtualKeyAuthAndPermissions(t *testing.T) {
	hmacKey := []byte("super-secret-hmac-key")
	rawToken := "vk_0123456789abcdef.my-random-secret-part"
	digest := computeHMAC(hmacKey, rawToken)

	secrets := secret.NewStore()
	if err := secrets.Upsert("v1", secret.Entry{
		Name: "aigw/vkey-hmac", Kind: secret.KindGeneric, Generic: hmacKey,
	}); err != nil {
		t.Fatal(err)
	}

	vk := &VirtualKey{
		Name:     "vk/vk_0123456789abcdef",
		KeyID:    "vk_0123456789abcdef",
		TeamID:   "team_alpha",
		MemberID: "member_001",
		Status:   StatusActive,
		Verifier: VirtualKeyVerifier{
			Version:    1,
			SecretName: "aigw/vkey-hmac",
			Digest:     digest,
		},
		AllowedRoutes: []string{"ai_chat"},
		AllowedModels: []string{"gpt-4o"},
	}

	// Ensure VirtualKeyVerifier never leaks digest in String or JSON.
	if strings.Contains(vk.Verifier.String(), string(digest)) || strings.Contains(fmt.Sprintf("%+v", vk), string(digest)) {
		t.Fatal("VirtualKeyVerifier.String leaked digest")
	}
	if b, _ := json.Marshal(vk.Verifier); strings.Contains(string(b), "digest") {
		t.Fatalf("VirtualKeyVerifier.MarshalJSON unexpectedly exposed digest: %s", b)
	}

	snap := &RuntimeSnapshot{
		TeamMembers: cowmap.FromMap(4, map[string]*TeamMember{
			"tm/team_alpha/member_001": {
				Name:     "tm/team_alpha/member_001",
				TeamID:   "team_alpha",
				MemberID: "member_001",
				Role:     RoleMember,
				Status:   StatusActive,
			},
		}),
		VirtualKeys: cowmap.FromMap(4, map[string]*VirtualKey{
			"vk_0123456789abcdef": vk,
		}),
	}

	// 1. Valid auth + route/model permissions.
	gotVK, id, authErr := AuthenticateVirtualKey(snap, secrets, "bearer "+rawToken)
	if authErr != nil {
		t.Fatalf("valid auth failed: %+v", authErr)
	}
	if id.TeamID != "team_alpha" || id.MemberID != "member_001" || id.VirtualKeyID != "vk_0123456789abcdef" || id.Role != RoleMember {
		t.Fatalf("unexpected identity: %+v", id)
	}
	if err := CheckRoutePermission(gotVK, "ai_chat"); err != nil {
		t.Fatalf("expected ai_chat allowed: %+v", err)
	}
	if err := CheckRoutePermission(gotVK, "other_route"); err == nil || err.StatusCode != 403 {
		t.Fatalf("expected 403 for disallowed route, got %+v", err)
	}
	if err := CheckModelPermission(gotVK, "gpt-4o"); err != nil {
		t.Fatalf("expected gpt-4o allowed: %+v", err)
	}
	if err := CheckModelPermission(gotVK, "claude-3"); err == nil || err.StatusCode != 403 {
		t.Fatalf("expected 403 for disallowed model, got %+v", err)
	}

	// 2. Empty allowlists must fail closed.
	emptyVK := *vk
	emptyVK.AllowedModels = nil
	emptyVK.AllowedRoutes = nil
	if err := CheckRoutePermission(&emptyVK, "ai_chat"); err == nil || err.StatusCode != 403 {
		t.Fatalf("empty AllowedRoutes must fail closed")
	}
	if err := CheckModelPermission(&emptyVK, "gpt-4o"); err == nil || err.StatusCode != 403 {
		t.Fatalf("empty AllowedModels must fail closed")
	}

	// 3. Wildcard allowlist permits any route/model.
	wildVK := *vk
	wildVK.AllowedModels = []string{"*"}
	wildVK.AllowedRoutes = []string{"*"}
	if err := CheckRoutePermission(&wildVK, "anything"); err != nil {
		t.Fatalf("wildcard route should pass: %+v", err)
	}
	if err := CheckModelPermission(&wildVK, "anything"); err != nil {
		t.Fatalf("wildcard model should pass: %+v", err)
	}

	// 4. Tampered secret -> 401 invalid_signature.
	if _, _, err := AuthenticateVirtualKey(snap, secrets, "Bearer vk_0123456789abcdef.wrong-secret"); err == nil || err.StatusCode != 401 || err.Reason != "invalid_signature" {
		t.Fatalf("expected 401 invalid_signature, got %+v", err)
	}

	// 5. Missing header / malformed -> 401.
	if _, _, err := AuthenticateVirtualKey(snap, secrets, ""); err == nil || err.StatusCode != 401 {
		t.Fatalf("expected 401 for missing header, got %+v", err)
	}

	// 6. Disabled VirtualKey -> 401 key_disabled.
	disabledVK := *vk
	disabledVK.Status = StatusDisabled
	snap.VirtualKeys = snap.VirtualKeys.Apply(map[string]*VirtualKey{vk.KeyID: &disabledVK}, nil)
	if _, _, err := AuthenticateVirtualKey(snap, secrets, "Bearer "+rawToken); err == nil || err.StatusCode != 401 || err.Reason != "key_disabled" {
		t.Fatalf("expected 401 key_disabled, got %+v", err)
	}
	snap.VirtualKeys = snap.VirtualKeys.Apply(map[string]*VirtualKey{vk.KeyID: vk}, nil)

	// 7. Disabled TeamMember -> 403 member_disabled.
	tmDisabled := &TeamMember{Name: "tm/team_alpha/member_001", TeamID: "team_alpha", MemberID: "member_001", Role: RoleMember, Status: StatusDisabled}
	snap.TeamMembers = snap.TeamMembers.Apply(map[string]*TeamMember{"tm/team_alpha/member_001": tmDisabled}, nil)
	if _, _, err := AuthenticateVirtualKey(snap, secrets, "Bearer "+rawToken); err == nil || err.StatusCode != 403 || err.Reason != "member_disabled" {
		t.Fatalf("expected 403 member_disabled, got %+v", err)
	}

	// 8. HMAC key rotation immediately invalidates old digest until verifier rotates.
	tmActive := *tmDisabled
	tmActive.Status = StatusActive
	snap.TeamMembers = snap.TeamMembers.Apply(map[string]*TeamMember{"tm/team_alpha/member_001": &tmActive}, nil)
	if err := secrets.Upsert("v2", secret.Entry{
		Name: "aigw/vkey-hmac", Kind: secret.KindGeneric, Generic: []byte("rotated-hmac-key"),
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := AuthenticateVirtualKey(snap, secrets, "Bearer "+rawToken); err == nil || err.StatusCode != 401 {
		t.Fatalf("expected 401 after HMAC key rotation, got %+v", err)
	}
}
