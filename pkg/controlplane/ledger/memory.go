package ledger

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/controlplane/pricing"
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
	reservations  map[string]*ReservationRecord
	entries       map[string][]LedgerEntry
	ttl           time.Duration
	pricingEngine *pricing.Engine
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

// SetPricingEngine attaches a dynamic pricing engine for automatic settlement
// pricing and query-time cost computation.
func (m *MemoryStore) SetPricingEngine(engine *pricing.Engine) {
	m.mu.Lock()
	m.pricingEngine = engine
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

func (m *MemoryStore) ListPricingRules(_ context.Context) ([]PricingRule, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]PricingRule, 0, len(m.rules))
	for _, r := range m.rules {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].PricingVersion != out[j].PricingVersion {
			return out[i].PricingVersion < out[j].PricingVersion
		}
		if out[i].Provider != out[j].Provider {
			return out[i].Provider < out[j].Provider
		}
		return out[i].UpstreamModel < out[j].UpstreamModel
	})
	return out, nil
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
	reqModel := ""
	if u, ok := m.usageByReq[ev.GetRequestUuid()]; ok {
		reqModel = u.GetRequestedModel()
		if ev.GetUpstreamModel() == "" && u.GetUpstreamModel() != "" {
			cp := proto.Clone(ev).(*aigwv1.BillingEvent)
			cp.UpstreamModel = u.GetUpstreamModel()
			return ComputeEventActualMicrosWithEngine(m.rules, m.pricingEngine, cp, reqModel)
		}
	}
	return ComputeEventActualMicrosWithEngine(m.rules, m.pricingEngine, ev, reqModel)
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

func (m *MemoryStore) ListRecentLedgerEntries(_ context.Context, teamID string, limit int) ([]LedgerEntry, error) {
	if limit <= 0 {
		limit = 100
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []LedgerEntry
	for _, list := range m.entries {
		for _, e := range list {
			if teamID != "" && e.TeamID != teamID {
				continue
			}
			out = append(out, e)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.After(out[j].CreatedAt) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *MemoryStore) ListUsageReports(_ context.Context, teamID string, limit int) ([]UsageLogRecord, error) {
	if limit <= 0 {
		limit = 100
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var bp *pricing.BlockPricer
	if m.pricingEngine != nil {
		bp = m.pricingEngine.NewBlockPricer()
	}
	out := make([]UsageLogRecord, 0, len(m.usageByEvent))
	for _, r := range m.usageByEvent {
		if teamID != "" && r.GetIdentity().GetTeamId() != teamID {
			continue
		}
		var occ time.Time
		if r.GetOccurredAt() != nil {
			occ = r.GetOccurredAt().AsTime().UTC()
		}
		var durMs, ttfbMs, ttftMs, tpotMs int64
		if r.GetDuration() != nil {
			durMs = r.GetDuration().AsDuration().Milliseconds()
		}
		if r.GetTtfb() != nil {
			ttfbMs = r.GetTtfb().AsDuration().Milliseconds()
		}
		if r.GetTtft() != nil {
			ttftMs = r.GetTtft().AsDuration().Milliseconds()
		}
		if r.GetTpot() != nil {
			tpotMs = r.GetTpot().AsDuration().Milliseconds()
		}
		prov := lastAttemptProvider(r.GetAttempts())
		costMicros, pricingSrc := computeDynamicUsageCost(
			bp, prov, r.GetIdentity().GetVirtualKeyId(),
			r.GetRequestedModel(), r.GetUpstreamModel(), occ,
			int64(r.GetPromptTokens()), int64(r.GetCompletionTokens()),
			int64(r.GetCachedInputTokens()), int64(r.GetCacheCreationTokens()),
		)
		out = append(out, UsageLogRecord{
			EventID:             r.GetEventId(),
			RequestUUID:         r.GetRequestUuid(),
			RequestID:           r.GetRequestId(),
			NodeID:              r.GetNodeId(),
			OccurredAt:          occ,
			DurationMs:          durMs,
			TTFBMs:              ttfbMs,
			TTFTMs:              ttftMs,
			TPOTMs:              tpotMs,
			TeamID:              r.GetIdentity().GetTeamId(),
			MemberID:            r.GetIdentity().GetMemberId(),
			VirtualKeyID:        r.GetIdentity().GetVirtualKeyId(),
			RequestedModel:      r.GetRequestedModel(),
			UpstreamModel:       r.GetUpstreamModel(),
			Provider:            prov,
			APIPath:             r.GetApiPath(),
			ResponseCode:        int(r.GetResponseCode()),
			FailureReason:       r.GetFailureReason(),
			TokenUsageSource:    r.GetTokenUsageSource().String(),
			PromptTokens:        int64(r.GetPromptTokens()),
			CompletionTokens:    int64(r.GetCompletionTokens()),
			TotalTokens:         int64(r.GetTotalTokens()),
			CachedInputTokens:   int64(r.GetCachedInputTokens()),
			CacheCreationTokens: int64(r.GetCacheCreationTokens()),
			ReasoningTokens:     int64(r.GetReasoningTokens()),
			PricingVersion:      r.GetPricingVersion(),
			Streamed:            r.GetStreamed(),
			UserPrompt:          r.GetUserPrompt(),
			EstimatedCostMicros: costMicros,
			PricingSource:       pricingSrc,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].OccurredAt.After(out[j].OccurredAt) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *MemoryStore) GetUsageSummary(_ context.Context, teamID string, since time.Time) (UsageSummary, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var sum UsageSummary
	var durSum, ttftSum, ttftCount int64
	var bp *pricing.BlockPricer
	if m.pricingEngine != nil {
		bp = m.pricingEngine.NewBlockPricer()
	}
	byModel := make(map[string]*ModelUsageStats)
	for _, r := range m.usageByEvent {
		if teamID != "" && r.GetIdentity().GetTeamId() != teamID {
			continue
		}
		var occ time.Time
		if r.GetOccurredAt() != nil {
			occ = r.GetOccurredAt().AsTime().UTC()
		}
		if !since.IsZero() && !occ.IsZero() && occ.Before(since) {
			continue
		}
		sum.TotalRequests++
		isErr := r.GetResponseCode() >= 400 || r.GetResponseCode() == 0
		if isErr {
			sum.ErrorRequests++
		}
		sum.PromptTokens += int64(r.GetPromptTokens())
		sum.CompletionTokens += int64(r.GetCompletionTokens())
		sum.TotalTokens += int64(r.GetTotalTokens())
		sum.CachedInputTokens += int64(r.GetCachedInputTokens())
		sum.CacheCreationTokens += int64(r.GetCacheCreationTokens())
		sum.ReasoningTokens += int64(r.GetReasoningTokens())
		if r.GetDuration() != nil {
			durSum += r.GetDuration().AsDuration().Milliseconds()
		}
		if r.GetTtft() != nil && r.GetTtft().AsDuration() > 0 {
			ttftSum += r.GetTtft().AsDuration().Milliseconds()
			ttftCount++
		}
		model := r.GetUpstreamModel()
		if model == "" {
			model = r.GetRequestedModel()
		}
		if model == "" {
			model = "unknown"
		}
		ms := byModel[model]
		if ms == nil {
			ms = &ModelUsageStats{Model: model}
			byModel[model] = ms
		}
		ms.Requests++
		if isErr {
			ms.Errors++
		}
		ms.PromptTokens += int64(r.GetPromptTokens())
		ms.CompletionTokens += int64(r.GetCompletionTokens())
		ms.TotalTokens += int64(r.GetTotalTokens())

		if bp != nil {
			costMicros, _ := computeDynamicUsageCost(
				bp, lastAttemptProvider(r.GetAttempts()), r.GetIdentity().GetVirtualKeyId(),
				r.GetRequestedModel(), r.GetUpstreamModel(), occ,
				int64(r.GetPromptTokens()), int64(r.GetCompletionTokens()),
				int64(r.GetCachedInputTokens()), int64(r.GetCacheCreationTokens()),
			)
			ms.SpendMicros += costMicros
			sum.ComputedSpendMicros += costMicros
		}
	}
	if sum.TotalRequests > 0 {
		sum.AvgDurationMs = durSum / sum.TotalRequests
	}
	if ttftCount > 0 {
		sum.AvgTTFTMs = ttftSum / ttftCount
	}
	for _, list := range m.entries {
		for _, e := range list {
			if teamID != "" && e.TeamID != teamID {
				continue
			}
			if !since.IsZero() && e.CreatedAt.Before(since) {
				continue
			}
			sum.SettledSpendMicros += e.DeltaMicros
		}
	}
	if sum.SettledSpendMicros != 0 {
		sum.TotalSpendMicros = sum.SettledSpendMicros
	} else {
		sum.TotalSpendMicros = sum.ComputedSpendMicros
	}
	sum.ByModel = make([]ModelUsageStats, 0, len(byModel))
	for _, ms := range byModel {
		sum.ByModel = append(sum.ByModel, *ms)
	}
	sort.Slice(sum.ByModel, func(i, j int) bool { return sum.ByModel[i].TotalTokens > sum.ByModel[j].TotalTokens })
	return sum, nil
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
