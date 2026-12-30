package policy

import (
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"go-voy/pkg/aigw"
)

// localLimiter is a single-process in-memory rate limiter used for
// BACKEND_LOCAL and for Redis-outage local scaled degradation.
type localLimiter struct {
	mu          sync.Mutex
	gcra        map[string]float64 // key -> TAT in ms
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
		gcra:    make(map[string]float64),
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

func (l *localLimiter) checkGCRA(key string, qpm, burst uint64, isShadow bool) (allowed, shadowBreached bool, remaining int64, resetAfter, retryAfter time.Duration) {
	if qpm == 0 || burst == 0 {
		return false, false, 0, 0, time.Second
	}
	nowMs := float64(l.nowFunc().UnixMilli())
	emission := 60000.0 / float64(qpm)
	limitSpan := float64(burst) * emission

	l.mu.Lock()
	defer l.mu.Unlock()
	curTat := l.gcra[key]
	baseTat := curTat
	if baseTat < nowMs {
		baseTat = nowMs
	}
	newTat := baseTat + emission
	limitAt := nowMs + limitSpan
	if newTat > limitAt {
		raMs := int64(math.Ceil(newTat - limitAt))
		if raMs < 1 {
			raMs = 1
		}
		rstMs := int64(math.Ceil(curTat - nowMs))
		if rstMs < 0 {
			rstMs = 0
		}
		if isShadow {
			return true, true, 0, time.Duration(rstMs) * time.Millisecond, time.Duration(raMs) * time.Millisecond
		}
		return false, false, 0, time.Duration(rstMs) * time.Millisecond, time.Duration(raMs) * time.Millisecond
	}
	l.gcra[key] = newTat
	rem := int64(math.Floor((limitAt - newTat) / emission))
	if rem < 0 {
		rem = 0
	}
	rstMs := int64(math.Ceil(newTat - nowMs))
	if rstMs < 0 {
		rstMs = 0
	}
	return true, false, rem, time.Duration(rstMs) * time.Millisecond, 0
}

func (l *localLimiter) rollbackGCRA(key string, qpm uint64) {
	if qpm == 0 {
		return
	}
	nowMs := float64(l.nowFunc().UnixMilli())
	emission := 60000.0 / float64(qpm)
	l.mu.Lock()
	defer l.mu.Unlock()
	curTat := l.gcra[key]
	if curTat <= nowMs {
		return
	}
	newTat := curTat - emission
	if newTat < nowMs {
		newTat = nowMs
	}
	l.gcra[key] = newTat
}

func (l *localLimiter) acquireConcurrencyMulti(key string, layer Layer, ttl time.Duration, policies []*aigw.RateLimitPolicy) (lease *ConcurrencyLease, allowed bool, breachedPol string, shadowBreaches []string) {
	now := l.nowFunc()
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
	cur := uint32(len(slots))
	for _, pol := range policies {
		if pol == nil || pol.Concurrency == nil {
			continue
		}
		if cur >= *pol.Concurrency {
			if pol.IsShadow() {
				shadowBreaches = append(shadowBreaches, pol.Name)
			} else if breachedPol == "" {
				breachedPol = pol.Name
			}
		}
	}
	if breachedPol != "" {
		return nil, false, breachedPol, shadowBreaches
	}
	slots[token] = exp
	return &ConcurrencyLease{
		Key:        key,
		Layer:      layer,
		Token:      token,
		Backend:    aigw.BackendLocal,
		TTL:        ttl,
		AcquiredAt: now,
		ExpiresAt:  exp,
	}, true, "", shadowBreaches
}

func (l *localLimiter) renewConcurrency(lease *ConcurrencyLease) {
	if lease == nil || lease.Key == "" {
		return
	}
	now := l.nowFunc()
	newExp := now.Add(lease.TTL)
	l.mu.Lock()
	if slots := l.conc[lease.Key]; slots != nil {
		if _, ok := slots[lease.Token]; ok {
			slots[lease.Token] = newExp
			lease.ExpiresAt = newExp
		}
	}
	l.mu.Unlock()
}

func (l *localLimiter) releaseConcurrencyKey(lease *ConcurrencyLease) {
	if lease == nil || lease.Key == "" {
		return
	}
	l.mu.Lock()
	if slots := l.conc[lease.Key]; slots != nil {
		delete(slots, lease.Token)
	}
	l.mu.Unlock()
}

func (l *localLimiter) reserveTPMMulti(counterKey, receiptKey string, layer Layer, reservationID string, estimated int64, policies []*aigw.RateLimitPolicy) (res *TPMReservation, allowed bool, breachedPol string, shadowBreaches []string, retryAfter time.Duration) {
	now := l.nowFunc()
	bucket, ra := MinuteBucket(now)

	l.mu.Lock()
	defer l.mu.Unlock()
	l.maybeCleanupLocked(now, bucket)
	if _, exists := l.tpmRes[receiptKey]; exists {
		return &TPMReservation{
			ReservationID: reservationID,
			CounterKey:    counterKey,
			ReceiptKey:    receiptKey,
			Layer:         layer,
			Estimated:     estimated,
			Backend:       aigw.BackendLocal,
		}, true, "", nil, 0
	}
	if estimated < 0 {
		return nil, false, "invalid_estimate", nil, ra
	}
	cur := l.tpm[counterKey].val
	for _, pol := range policies {
		if pol == nil || pol.TPM == nil {
			continue
		}
		if uint64(cur)+uint64(estimated) > *pol.TPM {
			if pol.IsShadow() {
				shadowBreaches = append(shadowBreaches, pol.Name)
			} else if breachedPol == "" {
				breachedPol = pol.Name
			}
		}
	}
	if breachedPol != "" {
		return nil, false, breachedPol, shadowBreaches, ra
	}
	l.tpm[counterKey] = localBucket{val: cur + estimated, bucket: bucket}
	l.tpmRes[receiptKey] = &localRes{
		counterKey: counterKey,
		estimated:  estimated,
		state:      QuotaReserved,
		createdAt:  now,
	}
	return &TPMReservation{
		ReservationID: reservationID,
		CounterKey:    counterKey,
		ReceiptKey:    receiptKey,
		Layer:         layer,
		Estimated:     estimated,
		Backend:       aigw.BackendLocal,
	}, true, "", shadowBreaches, 0
}

func (l *localLimiter) settleTPMKey(res *TPMReservation, actual int64) {
	if res == nil || res.ReceiptKey == "" {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	r := l.tpmRes[res.ReceiptKey]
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

func (l *localLimiter) releaseTPMKey(res *TPMReservation) {
	if res == nil || res.ReceiptKey == "" {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	r := l.tpmRes[res.ReceiptKey]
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
