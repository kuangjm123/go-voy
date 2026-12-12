// Package policy implements QPM, TPM, concurrency lease, and daily/monthly
// quota enforcement for the AI Gateway using atomic Redis Lua scripts and a
// single-process local limiter.
package policy

import (
	"context"
	"errors"
	"time"

	"go-voy/pkg/aigw"
)

// ErrBackendUnavailable is returned when Redis fails/times out and the policy
// is configured with FailClosed.
var ErrBackendUnavailable = errors.New("policy backend unavailable")

// QuotaState tracks the lifecycle of a single request's quota reservation.
type QuotaState string

const (
	QuotaNew      QuotaState = "NEW"
	QuotaReserved QuotaState = "RESERVED"
	QuotaSettled  QuotaState = "SETTLED"
	QuotaReleased QuotaState = "RELEASED"
	QuotaUnknown  QuotaState = "UNKNOWN"
)

// ConcurrencyLease represents an acquired concurrency slot with a unique token
// so release never deletes a different request's renewed/reused lease.
type ConcurrencyLease struct {
	PolicyName string
	ScopeKey   string
	Token      string
	Backend    aigw.RateLimitBackend
	ExpiresAt  time.Time
}

// TPMReservation represents a pre-request token-per-minute reservation.
type TPMReservation struct {
	ReservationID string
	PolicyName    string
	ScopeKey      string
	WindowKey     string
	Estimated     int64
	Backend       aigw.RateLimitBackend
}

// QuotaReservation represents a pre-request daily/monthly quota reservation.
type QuotaReservation struct {
	ReservationID string
	PolicyName    string
	ScopeKey      string
	PeriodKey     string
	Unit          aigw.QuotaUnit
	Currency      string
	Estimated     int64
	SoftBreached  bool
}

// Engine enforces rate limits and quotas.
type Engine interface {
	CheckQPM(ctx context.Context, pol *aigw.RateLimitPolicy, scopeKey string) (allowed bool, retryAfter time.Duration, err error)
	AcquireConcurrency(ctx context.Context, pol *aigw.RateLimitPolicy, scopeKey string, ttl time.Duration) (lease *ConcurrencyLease, allowed bool, err error)
	ReleaseConcurrency(ctx context.Context, lease *ConcurrencyLease) error

	ReserveTPM(ctx context.Context, pol *aigw.RateLimitPolicy, scopeKey, reservationID string, estimated int64) (res *TPMReservation, allowed bool, retryAfter time.Duration, err error)
	SettleTPM(ctx context.Context, res *TPMReservation, actual int64) error
	ReleaseTPM(ctx context.Context, res *TPMReservation) error

	ReserveQuota(ctx context.Context, pol *aigw.QuotaPolicy, scopeKey, reservationID string, estimated int64, now time.Time) (res *QuotaReservation, allowed bool, err error)
	SettleQuota(ctx context.Context, res *QuotaReservation, actual int64) error
	ReleaseQuota(ctx context.Context, res *QuotaReservation) error
	MarkQuotaUnknown(ctx context.Context, res *QuotaReservation) error

	Close() error
}
