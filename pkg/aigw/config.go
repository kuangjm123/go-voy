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

// RateLimitBackend selects Redis vs single-process local limiting.
type RateLimitBackend int

const (
	BackendRedis RateLimitBackend = iota + 1
	BackendLocal
)

// QuotaPeriod defines daily, monthly, or lifetime quota window.
type QuotaPeriod int

const (
	PeriodDaily QuotaPeriod = iota + 1
	PeriodMonthly
	PeriodLifetime
)

// QuotaUnit defines token vs micros quota accounting.
type QuotaUnit int

const (
	UnitTokens QuotaUnit = iota + 1
	UnitMicros
)

// EnforcementMode controls whether a policy blocks or shadows traffic.
type EnforcementMode int

const (
	EnforcementEnforce EnforcementMode = iota + 1
	EnforcementShadow
)

// String returns the canonical enforcement mode name.
func (m EnforcementMode) String() string {
	if m == EnforcementShadow {
		return "SHADOW"
	}
	return "ENFORCE"
}

// TrafficPriority defines traffic class for load shedding and capacity caps.
type TrafficPriority int

const (
	PriorityP0Critical TrafficPriority = iota + 1
	PriorityP1Normal
	PriorityP2Batch
)

// String returns the canonical priority label.
func (p TrafficPriority) String() string {
	switch p {
	case PriorityP0Critical:
		return "P0"
	case PriorityP2Batch:
		return "P2"
	default:
		return "P1"
	}
}

// EffectivePriority returns P1Normal when unset.
func (p TrafficPriority) Effective() TrafficPriority {
	if p == 0 {
		return PriorityP1Normal
	}
	return p
}

// ModelMatch narrows a rate-limit policy to specific models or per-model buckets.
type ModelMatch struct {
	Models     []string
	BucketName string
	PerModel   bool
}

// MatchBucket returns the bucket name and true if this ModelMatch applies to
// canonicalModel. When ModelMatch is nil or empty, returns ("", true).
func (mm *ModelMatch) MatchBucket(canonicalModel string) (string, bool) {
	if mm == nil || (len(mm.Models) == 0 && !mm.PerModel) {
		return "", true
	}
	if mm.PerModel {
		if canonicalModel == "" {
			return "", false
		}
		return canonicalModel, true
	}
	for _, m := range mm.Models {
		if m == canonicalModel {
			if mm.BucketName != "" {
				return mm.BucketName, true
			}
			return canonicalModel, true
		}
	}
	return "", false
}

// UnpricedModelPolicy determines how models absent from PricingCatalog are billed.
type UnpricedModelPolicy string

const (
	UnpricedDefaultRate UnpricedModelPolicy = "DEFAULT_RATE"
	UnpricedTokenOnly   UnpricedModelPolicy = "TOKEN_ONLY"
	UnpricedReject      UnpricedModelPolicy = "REJECT"
)

// PricingCatalog carries dynamic model pricing compiled by control plane over xDS.
type PricingCatalog struct {
	Name                     string
	PricingVersion           string
	BaseCurrency             string
	UnpricedModelPolicy      UnpricedModelPolicy
	DefaultInputMicrosPer1M  int64
	DefaultOutputMicrosPer1M int64
	CatalogJSON              []byte
}

// Team holds team-level status, priority, and bound policies.
type Team struct {
	Name              string
	TeamID            string
	Status            Status
	Priority          TrafficPriority
	RateLimitPolicies []string
	QuotaPolicies     []string
}

// TeamMember binds a stable member ID to a stable team ID.
type TeamMember struct {
	Name              string
	TeamID            string
	MemberID          string
	UserID            string
	Role              Role
	Status            Status
	RateLimitPolicies []string
	QuotaPolicies     []string
}

// StableSubjectID returns "<team_id>/<user_id>" when user_id is set,
// otherwise "<team_id>/<member_id>".
func (m *TeamMember) StableSubjectID() string {
	if m == nil {
		return ""
	}
	if m.UserID != "" {
		return m.TeamID + "/" + m.UserID
	}
	return m.TeamID + "/" + m.MemberID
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
	Name              string
	KeyID             string
	Verifier          VirtualKeyVerifier
	TeamID            string
	MemberID          string
	Status            Status
	AllowedModels        []string
	AllowedRoutes        []string
	RateLimitPolicies    []string
	PriorityOverride     TrafficPriority
	LifetimeBudgetMicros uint64
}

// RateLimitPolicy configures GCRA QPM/burst, TPM, and concurrency limits.
type RateLimitPolicy struct {
	Name             string
	QPM              *uint64
	Burst            *uint64
	TPM              *uint64
	Concurrency      *uint32
	FailureMode      FailureMode
	OperationTimeout time.Duration
	Estimation       TokenEstimationStrategy
	Backend          RateLimitBackend
	ModelMatch       *ModelMatch
	EnforcementMode  EnforcementMode
}

// EffectiveBurst returns the configured burst or default max(1, ceil(qpm/6)).
func (p *RateLimitPolicy) EffectiveBurst() uint64 {
	if p == nil || p.QPM == nil {
		return 1
	}
	if p.Burst != nil && *p.Burst > 0 {
		return *p.Burst
	}
	b := (*p.QPM + 5) / 6
	if b < 1 {
		b = 1
	}
	return b
}

// IsShadow reports whether this rate-limit policy runs in shadow mode.
func (p *RateLimitPolicy) IsShadow() bool {
	return p != nil && p.EnforcementMode == EnforcementShadow
}

// QuotaPolicy configures daily/monthly token or micros quota reservations.
type QuotaPolicy struct {
	Name                           string
	Period                         QuotaPeriod
	Timezone                       string
	Unit                           QuotaUnit
	Currency                       string
	HardLimit                      uint64
	SoftLimit                      *uint64
	MaxReservation                 uint64
	FailureMode                    FailureMode
	EnforcementMode                EnforcementMode
	AllowBoundedOverdraftOnFailure bool
	TotalOverdraftBudget           *uint64
}

// IsShadow reports whether this quota policy runs in shadow mode.
func (p *QuotaPolicy) IsShadow() bool {
	return p != nil && p.EnforcementMode == EnforcementShadow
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
	Supply           TargetSupplyLimits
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
