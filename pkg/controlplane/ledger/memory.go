package ledger

import (
	"context"
	"errors"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	aigwv1 "go-voy/api/aigw/v1"
)

const defaultReservationTTL = 15 * time.Minute

// MemoryStore is a concurrent-safe, transactional in-memory LedgerStore for
// deterministic unit and E2E testing without external database dependencies.
type MemoryStore struct {
	mu           sync.Mutex
	failNextErr  error
	rules        map[pricingKey]PricingRule
	usageByEvent map[string]*aigwv1.UsageReport
	usageByReq   map[string]*aigwv1.UsageReport
	billingSeen  map[string]*aigwv1.BillingEvent
	reservations map[string]*ReservationRecord
	entries      map[string][]LedgerEntry
	ttl          time.Duration
}

// NewMemoryStore creates an initialized MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		rules:        make(map[pricingKey]PricingRule),
		usageByEvent: make(map[string]*aigwv1.UsageReport),
		usageByReq:   make(map[string]*aigwv1.UsageReport),
		billingSeen:  make(map[string]*aigwv1.BillingEvent),
		reservations: make(map[string]*ReservationRecord),
		entries:      make(map[string][]LedgerEntry),
		ttl:          defaultReservationTTL,
	}
}

// SetReservationTTL overrides the default reservation expiration window (for tests).
func (m *MemoryStore) SetReservationTTL(d time.Duration) {
	m.mu.Lock()
	m.ttl = d
	m.mu.Unlock()
}

// InjectTransientError causes the next SaveUsageReport/ApplyBillingEvent call to fail once.
func (m *MemoryStore) InjectTransientError(err error) {
	m.mu.Lock()
	m.failNextErr = err
	m.mu.Unlock()
}

func (m *MemoryStore) UpsertPricingRule(_ context.Context, rule PricingRule) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rules[pricingKey{version: rule.PricingVersion, provider: rule.Provider, model: rule.UpstreamModel}] = rule
	return nil
}

func (m *MemoryStore) SaveUsageReport(_ context.Context, report *aigwv1.UsageReport) (bool, error) {
	if report == nil || report.GetEventId() == "" || report.GetRequestUuid() == "" {
		return false, errors.New("invalid usage report")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failNextErr != nil {
		err := m.failNextErr
		m.failNextErr = nil
		return false, err
	}
	if _, dup := m.usageByEvent[report.GetEventId()]; dup {
		return true, nil
	}
	cp := proto.Clone(report).(*aigwv1.UsageReport)
	m.usageByEvent[report.GetEventId()] = cp
	m.usageByReq[report.GetRequestUuid()] = cp
	return false, nil
}

func (m *MemoryStore) ApplyBillingEvent(_ context.Context, ev *aigwv1.BillingEvent) (duplicate bool, conflict bool, err error) {
	if ev == nil || ev.GetEventId() == "" || ev.GetReservationId() == "" {
		return false, false, errors.New("invalid billing event")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failNextErr != nil {
		e := m.failNextErr
		m.failNextErr = nil
		return false, false, e
	}
	if _, dup := m.billingSeen[ev.GetEventId()]; dup {
		return true, false, nil
	}
	m.billingSeen[ev.GetEventId()] = proto.Clone(ev).(*aigwv1.BillingEvent)

	now := time.Now().UTC()
	if ev.GetOccurredAt() != nil {
		now = ev.GetOccurredAt().AsTime().UTC()
	}

	resID := ev.GetReservationId()
	res := m.reservations[resID]
	var teamID, memberID, vkID string
	if ev.GetIdentity() != nil {
		teamID = ev.GetIdentity().GetTeamId()
		memberID = ev.GetIdentity().GetMemberId()
		vkID = ev.GetIdentity().GetVirtualKeyId()
	}

	switch ev.GetEventType() {
	case aigwv1.BillingEventType_BILLING_RESERVE:
		est := int64(0)
		if ev.EstimatedAmountMicros != nil {
			est = *ev.EstimatedAmountMicros
		}
		if res == nil {
			m.reservations[resID] = &ReservationRecord{
				ReservationID:   resID,
				RequestUUID:     ev.GetRequestUuid(),
				TeamID:          teamID,
				MemberID:        memberID,
				VirtualKeyID:    vkID,
				State:           StateReserved,
				Currency:        ev.GetCurrency(),
				EstimatedMicros: est,
				PricingVersion:  ev.GetPricingVersion(),
				ExpiresAt:       now.Add(m.ttl),
				CreatedAt:       now,
				UpdatedAt:       now,
			}
			m.entries[resID] = append(m.entries[resID], LedgerEntry{
				EventID:       ev.GetEventId(),
				ReservationID: resID,
				RequestUUID:   ev.GetRequestUuid(),
				TeamID:        teamID,
				EntryType:     EntryReserveHold,
				Currency:      ev.GetCurrency(),
				DeltaMicros:   est,
				Reason:        ev.GetReason(),
				CreatedAt:     now,
			})
			return false, false, nil
		}
		// Out-of-order: SETTLE or RELEASE already created & finalized the reservation.
		return false, true, nil

	case aigwv1.BillingEventType_BILLING_SETTLE:
		actual := m.resolveActualLocked(ev)
		if res == nil {
			m.reservations[resID] = &ReservationRecord{
				ReservationID:  resID,
				RequestUUID:    ev.GetRequestUuid(),
				TeamID:         teamID,
				MemberID:       memberID,
				VirtualKeyID:   vkID,
				State:          StateSettled,
				Currency:       ev.GetCurrency(),
				ActualMicros:   &actual,
				PricingVersion: ev.GetPricingVersion(),
				ExpiresAt:      now.Add(m.ttl),
				CreatedAt:      now,
				UpdatedAt:      now,
			}
			m.entries[resID] = append(m.entries[resID], LedgerEntry{
				EventID:       ev.GetEventId(),
				ReservationID: resID,
				RequestUUID:   ev.GetRequestUuid(),
				TeamID:        teamID,
				EntryType:     EntrySettleAdjust,
				Currency:      ev.GetCurrency(),
				DeltaMicros:   actual,
				Reason:        ev.GetReason(),
				CreatedAt:     now,
			})
			return false, false, nil
		}
		if res.State != StateReserved && res.State != StateUnknown && res.State != StateExpired {
			return false, true, nil
		}
		held := m.sumLocked(resID)
		diff := actual - held
		m.entries[resID] = append(m.entries[resID], LedgerEntry{
			EventID:       ev.GetEventId(),
			ReservationID: resID,
			RequestUUID:   res.RequestUUID,
			TeamID:        res.TeamID,
			EntryType:     EntrySettleAdjust,
			Currency:      res.Currency,
			DeltaMicros:   diff,
			Reason:        ev.GetReason(),
			CreatedAt:     now,
		})
		res.State = StateSettled
		res.ActualMicros = &actual
		res.UpdatedAt = now
		return false, false, nil

	case aigwv1.BillingEventType_BILLING_RELEASE:
		if res == nil {
			zero := int64(0)
			m.reservations[resID] = &ReservationRecord{
				ReservationID:  resID,
				RequestUUID:    ev.GetRequestUuid(),
				TeamID:         teamID,
				MemberID:       memberID,
				VirtualKeyID:   vkID,
				State:          StateReleased,
				Currency:       ev.GetCurrency(),
				ActualMicros:   &zero,
				PricingVersion: ev.GetPricingVersion(),
				ExpiresAt:      now.Add(m.ttl),
				CreatedAt:      now,
				UpdatedAt:      now,
			}
			return false, false, nil
		}
		if res.State != StateReserved {
			return false, true, nil
		}
		held := m.sumLocked(resID)
		zero := int64(0)
		if held != 0 {
			m.entries[resID] = append(m.entries[resID], LedgerEntry{
				EventID:       ev.GetEventId(),
				ReservationID: resID,
				RequestUUID:   res.RequestUUID,
				TeamID:        res.TeamID,
				EntryType:     EntryReleaseUnhold,
				Currency:      res.Currency,
				DeltaMicros:   -held,
				Reason:        ev.GetReason(),
				CreatedAt:     now,
			})
		}
		res.State = StateReleased
		res.ActualMicros = &zero
		res.UpdatedAt = now
		return false, false, nil

	case aigwv1.BillingEventType_BILLING_UNKNOWN:
		if res == nil {
			m.reservations[resID] = &ReservationRecord{
				ReservationID:  resID,
				RequestUUID:    ev.GetRequestUuid(),
				TeamID:         teamID,
				MemberID:       memberID,
				VirtualKeyID:   vkID,
				State:          StateUnknown,
				Currency:       ev.GetCurrency(),
				PricingVersion: ev.GetPricingVersion(),
				ExpiresAt:      now.Add(m.ttl),
				CreatedAt:      now,
				UpdatedAt:      now,
			}
			return false, false, nil
		}
		if res.State != StateReserved {
			return false, true, nil
		}
		res.State = StateUnknown
		res.UpdatedAt = now
		return false, false, nil

	case aigwv1.BillingEventType_BILLING_EXPIRE:
		if res == nil || res.State != StateReserved {
			return false, true, nil
		}
		res.State = StateExpired
		res.UpdatedAt = now
		m.entries[resID] = append(m.entries[resID], LedgerEntry{
			EventID:       ev.GetEventId(),
			ReservationID: resID,
			RequestUUID:   res.RequestUUID,
			TeamID:        res.TeamID,
			EntryType:     EntryExpireMark,
			Currency:      res.Currency,
			DeltaMicros:   0,
			Reason:        ev.GetReason(),
			CreatedAt:     now,
		})
		return false, false, nil

	case aigwv1.BillingEventType_BILLING_ADJUST:
		if res == nil {
			return false, true, nil
		}
		var delta int64
		if ev.ActualAmountMicros != nil {
			delta = *ev.ActualAmountMicros
		}
		m.entries[resID] = append(m.entries[resID], LedgerEntry{
			EventID:       ev.GetEventId(),
			ReservationID: resID,
			RequestUUID:   res.RequestUUID,
			TeamID:        res.TeamID,
			EntryType:     EntryManualAdjust,
			Currency:      res.Currency,
			DeltaMicros:   delta,
			Reason:        ev.GetReason(),
			CreatedAt:     now,
		})
		total := m.sumLocked(resID)
		res.ActualMicros = &total
		res.State = StateSettled
		res.UpdatedAt = now
		return false, false, nil

	default:
		return false, false, errors.New("unsupported billing event type")
	}
}

func (m *MemoryStore) resolveActualLocked(ev *aigwv1.BillingEvent) int64 {
	if len(ev.GetAttempts()) > 0 {
		last := ev.GetAttempts()[len(ev.GetAttempts())-1]
		for k, rule := range m.rules {
			if k.version == ev.GetPricingVersion() && k.provider == last.GetProvider() {
				return ComputeMicros(rule, ev.GetPromptTokens(), ev.GetCompletionTokens())
			}
		}
	}
	if u, ok := m.usageByReq[ev.GetRequestUuid()]; ok && u.GetUpstreamModel() != "" {
		for k, rule := range m.rules {
			if k.version == ev.GetPricingVersion() && k.model == u.GetUpstreamModel() {
				return ComputeMicros(rule, ev.GetPromptTokens(), ev.GetCompletionTokens())
			}
		}
	}
	return ComputeEventActualMicros(m.rules, ev)
}

func (m *MemoryStore) sumLocked(reservationID string) int64 {
	var sum int64
	for _, e := range m.entries[reservationID] {
		sum += e.DeltaMicros
	}
	return sum
}

func (m *MemoryStore) GetReservation(_ context.Context, reservationID string) (*ReservationRecord, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.reservations[reservationID]
	if !ok {
		return nil, false, nil
	}
	cp := *r
	if r.ActualMicros != nil {
		v := *r.ActualMicros
		cp.ActualMicros = &v
	}
	return &cp, true, nil
}

func (m *MemoryStore) GetUsageByRequestUUID(_ context.Context, requestUUID string) (*aigwv1.UsageReport, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.usageByReq[requestUUID]
	if !ok {
		return nil, false, nil
	}
	return proto.Clone(u).(*aigwv1.UsageReport), true, nil
}

func (m *MemoryStore) LedgerSum(_ context.Context, reservationID string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sumLocked(reservationID), nil
}

func (m *MemoryStore) LedgerEntries(_ context.Context, reservationID string) ([]LedgerEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]LedgerEntry(nil), m.entries[reservationID]...), nil
}

func (m *MemoryStore) ListExpiredReservations(_ context.Context, now time.Time) ([]*ReservationRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*ReservationRecord
	for _, r := range m.reservations {
		if r.State == StateReserved && !r.ExpiresAt.After(now) {
			cp := *r
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (m *MemoryStore) ListUnknownWithUsage(_ context.Context) ([]UnknownReconcileCandidate, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []UnknownReconcileCandidate
	for _, r := range m.reservations {
		if r.State != StateUnknown && r.State != StateExpired {
			continue
		}
		if u, ok := m.usageByReq[r.RequestUUID]; ok {
			src := u.GetTokenUsageSource()
			if src == aigwv1.TokenUsageSource_TOKEN_USAGE_UPSTREAM || src == aigwv1.TokenUsageSource_TOKEN_USAGE_ESTIMATED {
				cp := *r
				out = append(out, UnknownReconcileCandidate{
					Reservation: &cp,
					Usage:       proto.Clone(u).(*aigwv1.UsageReport),
				})
			}
		}
	}
	return out, nil
}
