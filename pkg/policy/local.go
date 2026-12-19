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
	mu          sync.Mutex
	qpm         map[string]localBucket
	tpm         map[string]localBucket
	tpmRes      map[string]*localRes
	conc        map[string]map[string]time.Time
	lastCleanup time.Time
	seq         atomic.Uint64
	nowFunc     func() time.Time
}

type localBucket struct {
	val    int64
	bucket int64
}

type localRes struct {
	counterKey string
	estimated  int64
	state      QuotaState
	createdAt  time.Time
}

func newLocalLimiter() *localLimiter {
	return &localLimiter{
		qpm:     make(map[string]localBucket),
		tpm:     make(map[string]localBucket),
		tpmRes:  make(map[string]*localRes),
		conc:    make(map[string]map[string]time.Time),
		nowFunc: time.Now,
	}
}

func (l *localLimiter) maybeCleanupLocked(now time.Time, curBucket int64) {
	if !l.lastCleanup.IsZero() && now.Sub(l.lastCleanup) < time.Minute {
		return
	}
	l.lastCleanup = now
	for k, b := range l.qpm {
		if b.bucket < curBucket-2 {
			delete(l.qpm, k)
		}
	}
	for k, b := range l.tpm {
		if b.bucket < curBucket-2 {
			delete(l.tpm, k)
		}
	}
	resCutoff := now.Add(-15 * time.Minute)
	for id, r := range l.tpmRes {
		if r.createdAt.Before(resCutoff) {
			delete(l.tpmRes, id)
		}
	}
	for k, slots := range l.conc {
		for tok, exp := range slots {
			if !now.Before(exp) {
				delete(slots, tok)
			}
		}
		if len(slots) == 0 {
			delete(l.conc, k)
		}
	}
}

func (l *localLimiter) checkQPM(policyName, scopeKey string, limit uint64) (bool, time.Duration) {
	now := l.nowFunc()
	bucket, retryAfter := MinuteBucket(now)
	key := fmt.Sprintf("%s:%s:%d", policyName, scopeKey, bucket)

	l.mu.Lock()
	defer l.mu.Unlock()
	l.maybeCleanupLocked(now, bucket)
	cur := l.qpm[key].val
	if uint64(cur+1) > limit {
		return false, retryAfter
	}
	l.qpm[key] = localBucket{val: cur + 1, bucket: bucket}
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
	l.maybeCleanupLocked(now, bucket)
	if _, exists := l.tpmRes[reservationID]; exists {
		return &TPMReservation{
			ReservationID: reservationID,
			PolicyName:    policyName,
			ScopeKey:      scopeKey,
			WindowKey:     cKey,
			Estimated:     estimated,
		}, true, 0
	}
	if estimated < 0 {
		return nil, false, retryAfter
	}
	cur := l.tpm[cKey].val
	if uint64(cur)+uint64(estimated) > limit {
		return nil, false, retryAfter
	}
	l.tpm[cKey] = localBucket{val: cur + estimated, bucket: bucket}
	l.tpmRes[reservationID] = &localRes{
		counterKey: cKey,
		estimated:  estimated,
		state:      QuotaReserved,
		createdAt:  now,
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
	b := l.tpm[r.counterKey]
	b.val += delta
	if b.val < 0 {
		b.val = 0
	}
	l.tpm[r.counterKey] = b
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
	b := l.tpm[r.counterKey]
	b.val -= r.estimated
	if b.val < 0 {
		b.val = 0
	}
	l.tpm[r.counterKey] = b
	r.state = QuotaReleased
}
