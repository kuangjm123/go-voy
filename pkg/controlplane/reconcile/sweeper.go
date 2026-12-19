// Package reconcile implements control-plane background sweepers for expired
// reservations and late-usage reconciliation of UNKNOWN reservations.
package reconcile

import (
	"context"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/controlplane/ledger"
	"go-voy/pkg/stats"
)

// Sweeper scans for expired reservations and reconciles UNKNOWN reservations
// against late-arriving UsageReports.
type Sweeper struct {
	store   ledger.LedgerStore
	expired *stats.Counter
}

// NewSweeper creates a Sweeper.
func NewSweeper(store ledger.LedgerStore, registry *stats.Registry) *Sweeper {
	s := &Sweeper{store: store}
	if registry != nil {
		s.expired = registry.Scope("billing.").Counter("reservation_expired_total")
	}
	return s
}

// SweepExpired marks overdue RESERVED reservations as EXPIRED (delta=0; never
// treated as free).
func (s *Sweeper) SweepExpired(ctx context.Context, now time.Time) (int, error) {
	items, err := s.store.ListExpiredReservations(ctx, now)
	if err != nil {
		return 0, err
	}
	swept := 0
	for _, r := range items {
		ev := &aigwv1.BillingEvent{
			EventId:       "expire:" + r.ReservationID,
			RequestUuid:   r.RequestUUID,
			ReservationId: r.ReservationID,
			OccurredAt:    timestamppb.New(now.UTC()),
			Identity: &aigwv1.RequestIdentity{
				TeamId:       r.TeamID,
				MemberId:     r.MemberID,
				VirtualKeyId: r.VirtualKeyID,
			},
			EventType:      aigwv1.BillingEventType_BILLING_EXPIRE,
			Currency:       r.Currency,
			PricingVersion: r.PricingVersion,
			Reason:         "reservation_swept",
		}
		dup, conflict, err := s.store.ApplyBillingEvent(ctx, ev)
		if err != nil {
			return swept, err
		}
		if !dup && !conflict {
			swept++
			if s.expired != nil {
				s.expired.Inc()
			}
		}
	}
	return swept, nil
}

// ReconcileUnknown settles UNKNOWN/EXPIRED reservations once a matching
// UsageReport with UPSTREAM or ESTIMATED usage has arrived.
func (s *Sweeper) ReconcileUnknown(ctx context.Context, now time.Time) (int, error) {
	cands, err := s.store.ListUnknownWithUsage(ctx)
	if err != nil {
		return 0, err
	}
	settled := 0
	for _, c := range cands {
		ev := &aigwv1.BillingEvent{
			EventId:       "reconcile-settle:" + c.Reservation.ReservationID,
			RequestUuid:   c.Reservation.RequestUUID,
			ReservationId: c.Reservation.ReservationID,
			OccurredAt:    timestamppb.New(now.UTC()),
			Identity: &aigwv1.RequestIdentity{
				TeamId:       c.Reservation.TeamID,
				MemberId:     c.Reservation.MemberID,
				VirtualKeyId: c.Reservation.VirtualKeyID,
			},
			EventType:           aigwv1.BillingEventType_BILLING_SETTLE,
			Currency:            c.Reservation.Currency,
			PromptTokens:        c.Usage.GetPromptTokens(),
			CompletionTokens:    c.Usage.GetCompletionTokens(),
			TotalTokens:         c.Usage.GetTotalTokens(),
			CachedInputTokens:   c.Usage.GetCachedInputTokens(),
			CacheCreationTokens: c.Usage.GetCacheCreationTokens(),
			ReasoningTokens:     c.Usage.GetReasoningTokens(),
			UpstreamModel:       c.Usage.GetUpstreamModel(),
			TokenUsageSource:    c.Usage.GetTokenUsageSource(),
			PricingVersion:      c.Reservation.PricingVersion,
			Attempts:            c.Usage.GetAttempts(),
			Reason:              "late_usage_reconciled",
		}
		dup, conflict, err := s.store.ApplyBillingEvent(ctx, ev)
		if err != nil {
			return settled, err
		}
		if !dup && !conflict {
			settled++
		}
	}
	return settled, nil
}

// Run periodically executes SweepExpired and ReconcileUnknown until ctx is canceled.
func (s *Sweeper) Run(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 10 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			_, _ = s.SweepExpired(ctx, now.UTC())
			_, _ = s.ReconcileUnknown(ctx, now.UTC())
		}
	}
}
