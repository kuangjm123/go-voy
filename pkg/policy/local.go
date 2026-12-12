package policy

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// localLimiter is a single-process in-memory rate limiter for BACKEND_LOCAL.
// It must never be advertised as a global/multi-replica limit.
type localLimiter struct {
	mu      sync.Mutex
	qpm     map[string]int64
	tpm     map[string]int64
	tpmRes  map[string]*localRes
	conc    map[string]map[string]time.Time
	seq     atomic.Uint64
	nowFunc func() time.Time
}

type localRes struct {
	counterKey string
	estimated  int64
	state      QuotaState
}

func newLocalLimiter() *localLimiter {
	return &localLimiter{
		qpm:     make(map[string]int64),
		tpm:     make(map[string]int64),
		tpmRes:  make(map[string]*localRes),
		conc:    make(map[string]map[string]time.Time),
		nowFunc: time.Now,
	}
}

func (l *localLimiter) checkQPM(policyName, scopeKey string, limit uint64) (bool, time.Duration) {
	now := l.nowFunc()
	bucket, retryAfter := MinuteBucket(now)
	key := fmt.Sprintf("%s:%s:%d", policyName, scopeKey, bucket)

	l.mu.Lock()
	defer l.mu.Unlock()
	cur := l.qpm[key]
	if uint64(cur+1) > limit {
		return false, retryAfter
	}
	l.qpm[key] = cur + 1
	return true, 0
}

func (l *localLimiter) acquireConcurrency(policyName, scopeKey string, limit uint32, ttl time.Duration) (*ConcurrencyLease, bool) {
	now := l.nowFunc()
	key := fmt.Sprintf("%s:%s", policyName, scopeKey)
	token := fmt.Sprintf("loc-%d-%d", now.UnixNano(), l.seq.Add(1))
	exp := now.Add(ttl)

	l.mu.Lock()
	defer l.mu.Unlock()
	slots := l.conc[key]
	if slots == nil {
		slots = make(map[string]time.Time)
		l.conc[key] = slots
	}
	for tok, t := range slots {
		if !now.Before(t) {
			delete(slots, tok)
		}
	}
	if uint32(len(slots)) >= limit {
		return nil, false
	}
	slots[token] = exp
	return &ConcurrencyLease{
		PolicyName: policyName,
		ScopeKey:   scopeKey,
		Token:      token,
		ExpiresAt:  exp,
	}, true
}

func (l *localLimiter) releaseConcurrency(lease *ConcurrencyLease) {
	if lease == nil {
		return
	}
	key := fmt.Sprintf("%s:%s", lease.PolicyName, lease.ScopeKey)
	l.mu.Lock()
	if slots := l.conc[key]; slots != nil {
		delete(slots, lease.Token)
	}
	l.mu.Unlock()
}

func (l *localLimiter) reserveTPM(policyName, scopeKey, reservationID string, limit uint64, estimated int64) (*TPMReservation, bool, time.Duration) {
	now := l.nowFunc()
	bucket, retryAfter := MinuteBucket(now)
	cKey := fmt.Sprintf("%s:%s:%d", policyName, scopeKey, bucket)

	l.mu.Lock()
	defer l.mu.Unlock()
	if _, exists := l.tpmRes[reservationID]; exists {
		return &TPMReservation{
			ReservationID: reservationID,
			PolicyName:    policyName,
			ScopeKey:      scopeKey,
			WindowKey:     cKey,
			Estimated:     estimated,
		}, true, 0
	}
	cur := l.tpm[cKey]
	if uint64(cur+estimated) > limit {
		return nil, false, retryAfter
	}
	l.tpm[cKey] = cur + estimated
	l.tpmRes[reservationID] = &localRes{
		counterKey: cKey,
		estimated:  estimated,
		state:      QuotaReserved,
	}
	return &TPMReservation{
		ReservationID: reservationID,
		PolicyName:    policyName,
		ScopeKey:      scopeKey,
		WindowKey:     cKey,
		Estimated:     estimated,
	}, true, 0
}

func (l *localLimiter) settleTPM(res *TPMReservation, actual int64) {
	if res == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	r := l.tpmRes[res.ReservationID]
	if r == nil || r.state != QuotaReserved {
		return
	}
	delta := actual - r.estimated
	next := l.tpm[r.counterKey] + delta
	if next < 0 {
		next = 0
	}
	l.tpm[r.counterKey] = next
	r.state = QuotaSettled
}

func (l *localLimiter) releaseTPM(res *TPMReservation) {
	if res == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	r := l.tpmRes[res.ReservationID]
	if r == nil || r.state != QuotaReserved {
		return
	}
	next := l.tpm[r.counterKey] - r.estimated
	if next < 0 {
		next = 0
	}
	l.tpm[r.counterKey] = next
	r.state = QuotaReleased
}
