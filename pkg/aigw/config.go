// Package aigw implements the AI Gateway domain logic: immutable runtime
// snapshots, model routing, provider pool selection, cooldown tracking,
// fallback attempt planning, and provider adapters. It has no dependency on
// xDS transport, HCM, or server wiring.
package aigw

import (
	"encoding/json"
	"fmt"
	"time"
)

// Status represents administrative state for a TeamMember or VirtualKey.
type Status int

const (
	StatusActive Status = iota + 1
	StatusDisabled
)

// Role represents a member's role within a team.
type Role int

const (
	RoleOwner Role = iota + 1
	RoleAdmin
	RoleMember
	RoleViewer
)

// String returns the canonical role name for usage/audit records.
func (r Role) String() string {
	switch r {
	case RoleOwner:
		return "OWNER"
	case RoleAdmin:
		return "ADMIN"
	case RoleMember:
		return "MEMBER"
	case RoleViewer:
		return "VIEWER"
	default:
		return "UNSPECIFIED"
	}
}

// FailureMode defines behavior when the policy backend (Redis) fails/times out.
type FailureMode int

const (
	FailOpen FailureMode = iota + 1
	FailClosed
)

// TokenEstimationStrategy selects pre-request prompt token estimation.
type TokenEstimationStrategy int

const (
	EstimationCharsDiv4 TokenEstimationStrategy = iota + 1
	EstimationProviderTokenizer
	EstimationMaxTokensOnly
)

// RateLimitScope defines the counter key granularity.
type RateLimitScope int

const (
	ScopeKey RateLimitScope = iota + 1
	ScopeMember
	ScopeTeam
	ScopeModel
	ScopeProvider
)

// String returns a low-cardinality scope name for metrics.
func (s RateLimitScope) String() string {
	switch s {
	case ScopeKey:
		return "key"
	case ScopeMember:
		return "member"
	case ScopeTeam:
		return "team"
	case ScopeModel:
		return "model"
	case ScopeProvider:
		return "provider"
	default:
		return "unknown"
	}
}

// RateLimitBackend selects Redis vs single-process local limiting.
type RateLimitBackend int

const (
	BackendRedis RateLimitBackend = iota + 1
	BackendLocal
)

// QuotaPeriod defines daily vs monthly quota window.
type QuotaPeriod int

const (
	PeriodDaily QuotaPeriod = iota + 1
	PeriodMonthly
)

// QuotaUnit defines token vs micros quota accounting.
type QuotaUnit int

const (
	UnitTokens QuotaUnit = iota + 1
	UnitMicros
)

// TeamMember binds a stable member ID to a stable team ID.
type TeamMember struct {
	Name     string
	TeamID   string
	MemberID string
	Role     Role
	Status   Status
}

// VirtualKeyVerifier holds the non-reversible HMAC-SHA256 verifier.
type VirtualKeyVerifier struct {
	Version    uint32
	SecretName string
	Digest     []byte
}

// String redacts the verifier digest.
func (v VirtualKeyVerifier) String() string {
	return fmt.Sprintf("verifier(v%d, secret=%s, [REDACTED])", v.Version, v.SecretName)
}

// MarshalJSON redacts the verifier digest.
func (v VirtualKeyVerifier) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Version    uint32 `json:"version"`
		SecretName string `json:"secret_name"`
		Redacted   bool   `json:"redacted"`
	}{
		Version:    v.Version,
		SecretName: v.SecretName,
		Redacted:   true,
	})
}

// VirtualKey holds authorization, route/model allowlists, and policy bindings.
type VirtualKey struct {
	Name            string
	KeyID           string
	Verifier        VirtualKeyVerifier
	TeamID          string
	MemberID        string
	Status          Status
	AllowedModels   []string
	AllowedRoutes   []string
	RateLimitPolicy string
	QuotaPolicy     string
}

// RateLimitPolicy configures QPM, TPM, and concurrency limits.
type RateLimitPolicy struct {
	Name             string
	Scope            RateLimitScope
	QPM              *uint64
	TPM              *uint64
	Concurrency      *uint32
	FailureMode      FailureMode
	OperationTimeout time.Duration
	Estimation       TokenEstimationStrategy
	Backend          RateLimitBackend
}

// QuotaPolicy configures daily/monthly token or micros quota reservations.
type QuotaPolicy struct {
	Name           string
	Period         QuotaPeriod
	Timezone       string
	Unit           QuotaUnit
	Currency       string
	HardLimit      uint64
	SoftLimit      *uint64
	MaxReservation uint64
	FailureMode    FailureMode
}

// TargetSelectionPolicy selects a target within a ProviderPool.
type TargetSelectionPolicy int

const (
	SelectionWeightedRoundRobin TargetSelectionPolicy = iota + 1
	SelectionWeightedRandom
	SelectionAdaptiveEWMA
)

// CooldownScope defines the key granularity for upstream cooldowns (e.g. 429).
type CooldownScope int

const (
	CooldownProviderCredential CooldownScope = iota + 1
	CooldownProvider
	CooldownCredential
	CooldownModel
)

// FallbackTrigger enumerates conditions that allow trying the next attempt.
type FallbackTrigger int

const (
	TriggerRateLimited FallbackTrigger = iota + 1
	TriggerServerError
	TriggerConnectFailure
	TriggerReset
	TriggerTimeout
)

// ModelMapping renames a requested model for a specific provider target.
type ModelMapping struct {
	RequestedModel string
	UpstreamModel  string
}

// ProviderTarget is one (cluster, credential_secret) attempt candidate.
type ProviderTarget struct {
	Name             string
	Cluster          string
	CredentialSecret string
	Weight           uint32
	Models           []ModelMapping
	Enabled          bool
}

// CooldownConfig controls temporary removal of a target/provider on error.
type CooldownConfig struct {
	Duration    time.Duration
	StatusCodes []int
	Scope       CooldownScope
}

// ProviderPool groups provider targets serving the same logical route.
type ProviderPool struct {
	Name      string
	Targets   []ProviderTarget
	Selection TargetSelectionPolicy
	Cooldown  *CooldownConfig
}

// FallbackPolicy defines cross-target / cross-pool retry and fallback rules.
type FallbackPolicy struct {
	Name                    string
	Triggers                []FallbackTrigger
	TargetRefs              []string
	MaxAttempts             int
	TotalTimeout            time.Duration
	PerTryTimeout           time.Duration
	RespectRetryAfter       bool
	MaxRetryAfter           time.Duration
	AllowRetryNonIdempotent bool
	RetriableStatusCodes    []int
}

// ProviderClusterInfo is the AI metadata decoded from a CDS cluster.
type ProviderClusterInfo struct {
	Cluster           string
	Provider          string
	BaseURL           string
	APIStyle          string
	SupportsStreaming bool
}
