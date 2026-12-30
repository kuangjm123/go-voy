package aigw

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"fmt"
	"regexp"
	"strings"
)

// SecretLookup provides read-only access to generic SDS secrets (satisfied by
// *secret.Store, immutable RuntimeBundle snapshots, and per-request credential
// maps).
type SecretLookup interface {
	GetGeneric(name string) ([]byte, uint64, bool)
}

var authKeyIDPattern = regexp.MustCompile(`^vk_[a-z0-9_]{5,29}$`)

// RequestIdentity is the authenticated team/member/key context attached to
// AIRequestContext.
type RequestIdentity struct {
	TeamID         string
	MemberID       string
	UserID         string
	StableMemberID string // team_id/user_id when user_id is set, else team_id/member_id
	VirtualKeyID   string
	Role           Role
}

// AuthError describes an authentication or authorization failure with a
// machine-readable reason for metrics and HTTP status mapping.
type AuthError struct {
	StatusCode int
	Reason     string
	Message    string
	Code       string
}

func (e *AuthError) Error() string {
	return e.Message
}

// ExtractBearerToken parses `Authorization: Bearer <token>` case-insensitively.
func ExtractBearerToken(authHeader string) (string, bool) {
	parts := strings.SplitN(strings.TrimSpace(authHeader), " ", 2)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return "", false
	}
	token := strings.TrimSpace(parts[1])
	if token == "" {
		return "", false
	}
	return token, true
}

// ExtractCredentialToken extracts a downstream VirtualKey token prioritizing
// `Authorization: Bearer <token>` and falling back to Anthropic-style `x-api-key`.
func ExtractCredentialToken(authHeader, xAPIKey string) (string, bool) {
	if tok, ok := ExtractBearerToken(authHeader); ok {
		return tok, true
	}
	if key := strings.TrimSpace(xAPIKey); key != "" {
		return key, true
	}
	return "", false
}

// AuthenticateVirtualKey verifies `<key_id>.<secret>` from an Authorization
// header against the immutable RuntimeSnapshot using constant-time HMAC-SHA256
// comparison. It never leaks the raw token or verifier digest in errors.
func AuthenticateVirtualKey(snap *RuntimeSnapshot, secrets SecretLookup, authHeader string) (*VirtualKey, RequestIdentity, *AuthError) {
	rawToken, ok := ExtractBearerToken(authHeader)
	if !ok {
		return nil, RequestIdentity{}, &AuthError{
			StatusCode: 401,
			Reason:     "missing_token",
			Message:    "missing or malformed Authorization Bearer token",
			Code:       "invalid_api_key",
		}
	}
	return authenticateVirtualKeyToken(snap, secrets, rawToken)
}

// AuthenticateVirtualKeyHeaders verifies `<key_id>.<secret>` extracted from
// either `Authorization: Bearer <token>` or `x-api-key: <token>`.
func AuthenticateVirtualKeyHeaders(snap *RuntimeSnapshot, secrets SecretLookup, authHeader, xAPIKey string) (*VirtualKey, RequestIdentity, *AuthError) {
	rawToken, ok := ExtractCredentialToken(authHeader, xAPIKey)
	if !ok {
		return nil, RequestIdentity{}, &AuthError{
			StatusCode: 401,
			Reason:     "missing_token",
			Message:    "missing or malformed virtual key credential",
			Code:       "invalid_api_key",
		}
	}
	return authenticateVirtualKeyToken(snap, secrets, rawToken)
}

func authenticateVirtualKeyToken(snap *RuntimeSnapshot, secrets SecretLookup, rawToken string) (*VirtualKey, RequestIdentity, *AuthError) {

	dot := strings.IndexByte(rawToken, '.')
	if dot <= 0 || dot == len(rawToken)-1 {
		return nil, RequestIdentity{}, &AuthError{
			StatusCode: 401,
			Reason:     "invalid_key",
			Message:    "invalid virtual key format",
			Code:       "invalid_api_key",
		}
	}
	keyID := rawToken[:dot]
	secretPart := rawToken[dot+1:]
	if !authKeyIDPattern.MatchString(keyID) || secretPart == "" {
		return nil, RequestIdentity{}, &AuthError{
			StatusCode: 401,
			Reason:     "invalid_key",
			Message:    "invalid virtual key format",
			Code:       "invalid_api_key",
		}
	}

	if snap == nil {
		return nil, RequestIdentity{}, &AuthError{
			StatusCode: 503,
			Reason:     "snapshot_warming",
			Message:    "gateway configuration warming",
			Code:       "warming",
		}
	}
	vk, exists := snap.VirtualKeys.Get(keyID)
	if !exists || vk == nil {
		return nil, RequestIdentity{}, &AuthError{
			StatusCode: 401,
			Reason:     "invalid_key",
			Message:    "invalid virtual key",
			Code:       "invalid_api_key",
		}
	}

	var hmacKey []byte
	var hasSecret bool
	if secrets != nil {
		hmacKey, _, hasSecret = secrets.GetGeneric(vk.Verifier.SecretName)
	}
	if !hasSecret || len(hmacKey) == 0 {
		return nil, RequestIdentity{}, &AuthError{
			StatusCode: 503,
			Reason:     "verifier_secret_missing",
			Message:    "authentication verifier unavailable",
			Code:       "auth_unavailable",
		}
	}

	mac := hmac.New(sha256.New, hmacKey)
	_, _ = mac.Write([]byte(rawToken))
	computed := mac.Sum(nil)
	if len(computed) != len(vk.Verifier.Digest) || subtle.ConstantTimeCompare(computed, vk.Verifier.Digest) != 1 {
		return nil, RequestIdentity{}, &AuthError{
			StatusCode: 401,
			Reason:     "invalid_signature",
			Message:    "invalid virtual key",
			Code:       "invalid_api_key",
		}
	}

	if vk.Status != StatusActive {
		return nil, RequestIdentity{}, &AuthError{
			StatusCode: 401,
			Reason:     "key_disabled",
			Message:    fmt.Sprintf("virtual key %s is disabled", keyID),
			Code:       "key_disabled",
		}
	}

	tmKey := "tm/" + vk.TeamID + "/" + vk.MemberID
	tm, tmOK := snap.TeamMembers.Get(tmKey)
	if !tmOK || tm == nil || tm.Status != StatusActive {
		return nil, RequestIdentity{}, &AuthError{
			StatusCode: 403,
			Reason:     "member_disabled",
			Message:    "team member is disabled or missing",
			Code:       "member_disabled",
		}
	}

	return vk, RequestIdentity{
		TeamID:         vk.TeamID,
		MemberID:       vk.MemberID,
		UserID:         tm.UserID,
		StableMemberID: tm.StableSubjectID(),
		VirtualKeyID:   vk.KeyID,
		Role:           tm.Role,
	}, nil
}

// CheckRoutePermission enforces fail-closed route allowlisting.
func CheckRoutePermission(vk *VirtualKey, routeName string) *AuthError {
	if vk == nil || !matchAllowList(vk.AllowedRoutes, routeName) {
		return &AuthError{
			StatusCode: 403,
			Reason:     "route_forbidden",
			Message:    "virtual key is not permitted to access this route",
			Code:       "route_forbidden",
		}
	}
	return nil
}

// CheckModelPermission enforces fail-closed model allowlisting.
func CheckModelPermission(vk *VirtualKey, model string) *AuthError {
	if vk == nil || !matchAllowList(vk.AllowedModels, model) {
		return &AuthError{
			StatusCode: 403,
			Reason:     "model_forbidden",
			Message:    fmt.Sprintf("virtual key is not permitted to use model %q", model),
			Code:       "model_forbidden",
		}
	}
	return nil
}

func matchAllowList(allowed []string, target string) bool {
	if len(allowed) == 0 {
		return false
	}
	for _, entry := range allowed {
		if entry == "*" || entry == target {
			return true
		}
	}
	return false
}
