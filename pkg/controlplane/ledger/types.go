// Package ledger implements the control-plane authoritative usage store,
// integer micros pricing, idempotent billing state machine, and double-entry
// ledger reconciliation.
package ledger

import (
	"context"
	_ "embed"
	"time"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/controlplane/pricing"
)

// SchemaSQL is the PostgreSQL DDL for control-plane ledger tables.
//
//go:embed schema.sql
var SchemaSQL string

// ReservationState represents the control-plane lifecycle of a billing reservation.
type ReservationState string

const (
	StateReserved ReservationState = "RESERVED"
	StateSettled  ReservationState = "SETTLED"
	StateReleased ReservationState = "RELEASED"
	StateUnknown  ReservationState = "UNKNOWN"
	StateExpired  ReservationState = "EXPIRED"
)

// EntryType identifies an immutable ledger entry mutation.
type EntryType string

const (
	EntryReserveHold   EntryType = "RESERVE_HOLD"
	EntrySettleAdjust  EntryType = "SETTLE_ADJUST"
	EntryReleaseUnhold EntryType = "RELEASE_UNHOLD"
	EntryExpireMark    EntryType = "EXPIRE_MARK"
	EntryManualAdjust  EntryType = "MANUAL_ADJUST"
)

// PricingRule defines integer micros per 1,000 tokens for one (version, provider, model).
type PricingRule struct {
	PricingVersion           string `json:"pricing_version"`
	Provider                 string `json:"provider"`
	UpstreamModel            string `json:"upstream_model"`
	Currency                 string `json:"currency"`
	InputMicrosPer1K         int64  `json:"input_micros_per_1k"`
	OutputMicrosPer1K        int64  `json:"output_micros_per_1k"`
	CachedInputMicrosPer1K   int64  `json:"cached_input_micros_per_1k,omitempty"`
	CacheCreationMicrosPer1K int64  `json:"cache_creation_micros_per_1k,omitempty"`
	ReasoningMicrosPer1K     int64  `json:"reasoning_micros_per_1k,omitempty"`
}

// UsageLogRecord is a read-friendly summary of one UsageReport row.
type UsageLogRecord struct {
	EventID             string    `json:"event_id"`
	RequestUUID         string    `json:"request_uuid"`
	RequestID           string    `json:"request_id"`
	NodeID              string    `json:"node_id"`
	OccurredAt          time.Time `json:"occurred_at"`
	DurationMs          int64     `json:"duration_ms"`
	TTFBMs              int64     `json:"ttfb_ms"`
	TTFTMs              int64     `json:"ttft_ms"`
	TPOTMs              int64     `json:"tpot_ms"`
	TeamID              string    `json:"team_id"`
	MemberID            string    `json:"member_id"`
	VirtualKeyID        string    `json:"virtual_key_id"`
	RequestedModel      string    `json:"requested_model"`
	UpstreamModel       string    `json:"upstream_model"`
	Provider            string    `json:"provider,omitempty"`
	APIPath             string    `json:"api_path"`
	ResponseCode        int       `json:"response_code"`
	FailureReason       string    `json:"failure_reason"`
	TokenUsageSource    string    `json:"token_usage_source"`
	PromptTokens        int64     `json:"prompt_tokens"`
	CompletionTokens    int64     `json:"completion_tokens"`
	TotalTokens         int64     `json:"total_tokens"`
	CachedInputTokens   int64     `json:"cached_input_tokens"`
	CacheCreationTokens int64     `json:"cache_creation_tokens"`
	ReasoningTokens     int64     `json:"reasoning_tokens"`
	PricingVersion      string    `json:"pricing_version"`
	Streamed            bool      `json:"streamed"`
	UserPrompt          string    `json:"user_prompt,omitempty"`
	EstimatedCostMicros int64     `json:"estimated_cost_micros,omitempty"`
	PricingSource       string    `json:"pricing_source,omitempty"`
}

// UsageSummary aggregates request counts, tokens, latency, and ledger spend.
type UsageSummary struct {
	TotalRequests       int64             `json:"total_requests"`
	ErrorRequests       int64             `json:"error_requests"`
	PromptTokens        int64             `json:"prompt_tokens"`
	CompletionTokens    int64             `json:"completion_tokens"`
	TotalTokens         int64             `json:"total_tokens"`
	CachedInputTokens   int64             `json:"cached_input_tokens"`
	CacheCreationTokens int64             `json:"cache_creation_tokens"`
	ReasoningTokens     int64             `json:"reasoning_tokens"`
	AvgDurationMs       int64             `json:"avg_duration_ms"`
	AvgTTFTMs           int64             `json:"avg_ttft_ms"`
	TotalSpendMicros    int64             `json:"total_spend_micros"`
	SettledSpendMicros  int64             `json:"settled_spend_micros,omitempty"`
	ComputedSpendMicros int64             `json:"computed_spend_micros,omitempty"`
	ByModel             []ModelUsageStats `json:"by_model"`
}

// ModelUsageStats aggregates usage metrics per upstream model.
type ModelUsageStats struct {
	Model            string `json:"model"`
	Requests         int64  `json:"requests"`
	Errors           int64  `json:"errors"`
	PromptTokens     int64  `json:"prompt_tokens"`
	CompletionTokens int64  `json:"completion_tokens"`
	TotalTokens      int64  `json:"total_tokens"`
	SpendMicros      int64  `json:"spend_micros,omitempty"`
}

// ReservationRecord is the persisted state of one reservation_id.
type ReservationRecord struct {
	ReservationID   string
	RequestUUID     string
	TeamID          string
	MemberID        string
	VirtualKeyID    string
	State           ReservationState
	Currency        string
	EstimatedMicros int64
	ActualMicros    *int64
	PricingVersion  string
	ExpiresAt       time.Time
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

// LedgerEntry is one immutable signed delta in micros (positive=hold/charge, negative=refund/release).
type LedgerEntry struct {
	EventID       string    `json:"event_id"`
	ReservationID string    `json:"reservation_id"`
	RequestUUID   string    `json:"request_uuid"`
	TeamID        string    `json:"team_id"`
	EntryType     EntryType `json:"entry_type"`
	Currency      string    `json:"currency"`
	DeltaMicros   int64     `json:"delta_micros"`
	Reason        string    `json:"reason"`
	CreatedAt     time.Time `json:"created_at"`
}

// UnknownReconcileCandidate pairs an UNKNOWN/EXPIRED reservation with a late
// UsageReport matched by request_uuid.
type UnknownReconcileCandidate struct {
	Reservation *ReservationRecord
	Usage       *aigwv1.UsageReport
}

// LedgerStore is the authoritative persistence boundary for usage and billing.
type LedgerStore interface {
	UpsertPricingRule(ctx context.Context, rule PricingRule) error
	ListPricingRules(ctx context.Context) ([]PricingRule, error)
	SaveUsageReport(ctx context.Context, report *aigwv1.UsageReport) (duplicate bool, err error)
	ApplyBillingEvent(ctx context.Context, ev *aigwv1.BillingEvent) (duplicate bool, conflict bool, err error)
	GetReservation(ctx context.Context, reservationID string) (*ReservationRecord, bool, error)
	GetUsageByRequestUUID(ctx context.Context, requestUUID string) (*aigwv1.UsageReport, bool, error)
	ListUsageReports(ctx context.Context, teamID string, limit int) ([]UsageLogRecord, error)
	GetUsageSummary(ctx context.Context, teamID string, since time.Time) (UsageSummary, error)
	LedgerSum(ctx context.Context, reservationID string) (int64, error)
	LedgerEntries(ctx context.Context, reservationID string) ([]LedgerEntry, error)
	ListRecentLedgerEntries(ctx context.Context, teamID string, limit int) ([]LedgerEntry, error)
	ListExpiredReservations(ctx context.Context, now time.Time) ([]*ReservationRecord, error)
	ListUnknownWithUsage(ctx context.Context) ([]UnknownReconcileCandidate, error)
}

// PricingEngineAware is optionally implemented by LedgerStore backends that
// support automatic catalog & override-based pricing resolution.
type PricingEngineAware interface {
	SetPricingEngine(engine *pricing.Engine)
}
