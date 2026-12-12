// Package ledger implements the control-plane authoritative usage store,
// integer micros pricing, idempotent billing state machine, and double-entry
// ledger reconciliation.
package ledger

import (
	"context"
	_ "embed"
	"time"

	aigwv1 "go-voy/api/aigw/v1"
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
	PricingVersion    string
	Provider          string
	UpstreamModel     string
	Currency          string
	InputMicrosPer1K  int64
	OutputMicrosPer1K int64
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
	EventID       string
	ReservationID string
	RequestUUID   string
	TeamID        string
	EntryType     EntryType
	Currency      string
	DeltaMicros   int64
	Reason        string
	CreatedAt     time.Time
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
	SaveUsageReport(ctx context.Context, report *aigwv1.UsageReport) (duplicate bool, err error)
	ApplyBillingEvent(ctx context.Context, ev *aigwv1.BillingEvent) (duplicate bool, conflict bool, err error)
	GetReservation(ctx context.Context, reservationID string) (*ReservationRecord, bool, error)
	GetUsageByRequestUUID(ctx context.Context, requestUUID string) (*aigwv1.UsageReport, bool, error)
	LedgerSum(ctx context.Context, reservationID string) (int64, error)
	LedgerEntries(ctx context.Context, reservationID string) ([]LedgerEntry, error)
	ListExpiredReservations(ctx context.Context, now time.Time) ([]*ReservationRecord, error)
	ListUnknownWithUsage(ctx context.Context) ([]UnknownReconcileCandidate, error)
}
