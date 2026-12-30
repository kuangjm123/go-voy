// Package policy implements GCRA QPM, multi-threshold TPM, concurrency leases
// with long-stream renewal, and multi-threshold daily/monthly quota ledgers
// for the AI Gateway using atomic Redis Lua scripts, pipelining, local scaled
// degradation, bounded local overdraft, and async compensation retry queues.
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

// GCRACheckRequest checks one GCRA QPM token bucket (VK or Route).
type GCRACheckRequest struct {
	Layer       Layer
	Subject     string
	ModelBucket string
	Policy      *aigw.RateLimitPolicy
}

// GCRAResult carries the outcome and remaining quota metadata of a GCRA check.
type GCRAResult struct {
	Allowed        bool
	ShadowBreached bool
	Limit          uint64
	Burst          uint64
	Remaining      int64
	ResetAfter     time.Duration
	RetryAfter     time.Duration
	Key            string
	QPM            uint64
	Layer          Layer
	PolicyName     string
	Backend        aigw.RateLimitBackend
}

// ConcurrencyBucketRequest acquires ONE lease in a shared concurrency ZSET
// while evaluating N policies atomically.
type ConcurrencyBucketRequest struct {
	Layer       Layer
	Subject     string
	ModelBucket string
	TTL         time.Duration
	Policies    []*aigw.RateLimitPolicy
}

// TPMBucketRequest reserves ONE estimated token amount in a shared TPM bucket
// while evaluating N policies atomically.
type TPMBucketRequest struct {
	Layer         Layer
	Subject       string
	ModelBucket   string
	ReservationID string
	Estimated     int64
	Policies      []*aigw.RateLimitPolicy
}

// QuotaLedgerRequest reserves ONCE in a unique subject quota ledger while
// evaluating N policies atomically.
type QuotaLedgerRequest struct {
	Layer         Layer
	StableID      string
	ReservationID string
	Unit          aigw.QuotaUnit
	Currency      string
	Period        aigw.QuotaPeriod
	Timezone      string
	Estimated     int64
	Now           time.Time
	Policies      []*aigw.QuotaPolicy
}

// Stage2Request batches all post-cache consumer checks into a single Redis pipeline.
type Stage2Request struct {
	Concurrency []ConcurrencyBucketRequest
	TPM         []TPMBucketRequest
	Quotas      []QuotaLedgerRequest
}

// Stage2Result captures all acquired leases/reservations or the first ENFORCE rejection.
type Stage2Result struct {
	Allowed            bool
	RejectedKind       string // "concurrency" | "tpm" | "quota"
	RejectedLayer      Layer
	RejectedPolicyName string
	RetryAfter         time.Duration
	SoftBreached       bool
	ShadowBreaches     []string
	ConcLeases         []*ConcurrencyLease
	TPMReservations    []*TPMReservation
	QuotaReservations  []*QuotaReservation
}

// ConcurrencyLease represents an acquired concurrency slot with a unique token
// so release/renew never touches a different request's lease.
type ConcurrencyLease struct {
	Key        string // aigw:conc:{<layer>:<subject>[|m:<mb>]}
	Layer      Layer
	Token      string
	Backend    aigw.RateLimitBackend
	TTL        time.Duration
	AcquiredAt time.Time
	ExpiresAt  time.Time
}

// TPMReservation represents a pre-request token-per-minute reservation.
type TPMReservation struct {
	ReservationID string
	CounterKey    string
	ReceiptKey    string
	Layer         Layer
	Estimated     int64
	Backend       aigw.RateLimitBackend
}

// QuotaReservation represents a pre-request daily/monthly quota reservation.
type QuotaReservation struct {
	ReservationID  string
	LedgerKey      string
	ReceiptKey     string
	Layer          Layer
	StableID       string
	PolicyName     string
	Period         aigw.QuotaPeriod
	Timezone       string
	PeriodKey      string
	Unit           aigw.QuotaUnit
	Currency       string
	Estimated      int64 // actual reserved amount (may be truncated)
	SoftBreached   bool
	LocalOverdraft bool // true if granted via bounded local overdraft during Redis outage
}

// Engine enforces multi-scope rate limits and quotas.
type Engine interface {
	CheckGCRA(ctx context.Context, req GCRACheckRequest) (*GCRAResult, error)
	RollbackGCRA(ctx context.Context, res *GCRAResult) error
	AcquireStage2(ctx context.Context, req Stage2Request) (*Stage2Result, error)
	RenewConcurrency(ctx context.Context, lease *ConcurrencyLease) error
	FinalizeBatch(ctx context.Context, leases []*ConcurrencyLease, tpmRes []*TPMReservation, quotaRes []*QuotaReservation, state QuotaState, actualTokens int64, actualMicros int64) error
	Close() error
}
