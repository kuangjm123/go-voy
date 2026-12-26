package runtime

import (
	"context"
	"fmt"
	"sync"
	"time"
)

const defaultDistributedLaneTTL = 2 * time.Minute

// LaneManager implements two-level concurrency lanes:
//   1. Member cap lane:  "group/<gid> <member>"
//   2. Account/Key lane: "<provider>/<credential_secret>"
//
// Lanes are always acquired in fixed order (member -> account) and released in
// reverse order to guarantee deadlock freedom. A global broadcast channel wakes
// waiting requests immediately whenever any lane releases a slot.
type LaneManager struct {
	mu     sync.Mutex
	inUse  map[string]int
	freed  chan struct{}
	kv     SharedKV
}

// NewLaneManager creates a LaneManager with optional Redis SharedKV.
func NewLaneManager(kv SharedKV) *LaneManager {
	return &LaneManager{
		inUse: make(map[string]int),
		freed: make(chan struct{}),
		kv:    kv,
	}
}

// MemberLaneKey returns the lane key for Group.Caps.
func MemberLaneKey(groupID, member string) string {
	return fmt.Sprintf("group/%s %s", groupID, member)
}

// AccountLaneKey returns the lane key for per-account/credential MaxConcurrency.
func AccountLaneKey(provider, credentialID string) string {
	return fmt.Sprintf("acct/%s/%s", provider, credentialID)
}

// LaneLease represents acquired member + account concurrency slots.
type LaneLease struct {
	mgr         *LaneManager
	memberKey   string
	memberTok   string
	accountKey  string
	accountTok  string
	releaseOnce sync.Once
}

// Release frees acquired lanes in reverse order (account -> member) and broadcasts wake-up.
func (l *LaneLease) Release() {
	if l == nil || l.mgr == nil {
		return
	}
	l.releaseOnce.Do(func() {
		if l.accountKey != "" {
			l.mgr.releaseOne(l.accountKey, l.accountTok)
		}
		if l.memberKey != "" {
			l.mgr.releaseOne(l.memberKey, l.memberTok)
		}
		l.mgr.NotifyFreed()
	})
}

// NotifyFreed wakes all waiters (called on lane release or rest expiration).
func (m *LaneManager) NotifyFreed() {
	if m == nil {
		return
	}
	m.mu.Lock()
	close(m.freed)
	m.freed = make(chan struct{})
	m.mu.Unlock()
}

// TryAcquire attempts non-blocking two-level acquisition (member -> account).
// Limits <= 0 mean unlimited for that level.
func (m *LaneManager) TryAcquire(ctx context.Context, memberKey string, memberCap int, accountKey string, accountCap int) (*LaneLease, bool) {
	if m == nil || (memberCap <= 0 && accountCap <= 0) {
		return &LaneLease{}, true
	}
	var mTok, aTok string
	if memberCap > 0 && memberKey != "" {
		tok, ok := m.tryOne(ctx, memberKey, memberCap)
		if !ok {
			return nil, false
		}
		mTok = tok
	}
	if accountCap > 0 && accountKey != "" {
		tok, ok := m.tryOne(ctx, accountKey, accountCap)
		if !ok {
			if memberCap > 0 && memberKey != "" {
				m.releaseOne(memberKey, mTok)
				m.NotifyFreed()
			}
			return nil, false
		}
		aTok = tok
	}
	lease := &LaneLease{mgr: m}
	if memberCap > 0 {
		lease.memberKey = memberKey
		lease.memberTok = mTok
	}
	if accountCap > 0 {
		lease.accountKey = accountKey
		lease.accountTok = aTok
	}
	return lease, true
}

// AcquireOrOverflow tries primary index first; if full and !waitFull, scans remaining
// ready candidates for a laneMate with an open slot; if all are full (or waitFull=true),
// waits on the broadcast freed channel until a slot opens or ctx expires.
func (m *LaneManager) AcquireOrOverflow(
	ctx context.Context,
	groupID string,
	candidates []PlannedCandidate,
	startIdx int,
	waitFull bool,
) (chosenIdx int, lease *LaneLease, overflowed bool, err error) {
	if len(candidates) == 0 || startIdx < 0 || startIdx >= len(candidates) {
		return -1, nil, false, context.Canceled
	}
	for {
		// 1. Try primary candidate at startIdx.
		c := candidates[startIdx]
		if l, ok := m.TryAcquire(ctx, MemberLaneKey(groupID, c.Member), c.MemberCap, AccountLaneKey(c.Provider, c.CredentialID), c.AccountCap); ok {
			return startIdx, l, false, nil
		}

		// 2. If !waitFull, scan subsequent ready candidates (laneMate overflow).
		if !waitFull {
			for i := startIdx + 1; i < len(candidates); i++ {
				alt := candidates[i]
				if alt.Bucket != "ready" && alt.Bucket != "busy" {
					continue
				}
				if l, ok := m.TryAcquire(ctx, MemberLaneKey(groupID, alt.Member), alt.MemberCap, AccountLaneKey(alt.Provider, alt.CredentialID), alt.AccountCap); ok {
					return i, l, true, nil
				}
			}
		}

		// 3. Wait for any slot release or timer poll (waitMate).
		m.mu.Lock()
		ch := m.freed
		m.mu.Unlock()

		timer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return -1, nil, false, ctx.Err()
		case <-ch:
			timer.Stop()
		case <-timer.C:
		}
	}
}

func (m *LaneManager) tryOne(ctx context.Context, key string, limit int) (string, bool) {
	if m.kv != nil {
		opCtx, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
		tok, ok, err := m.kv.AcquireLane(opCtx, "rg:lane:"+key, limit, defaultDistributedLaneTTL)
		cancel()
		if err == nil {
			return tok, ok
		}
		// Fail-open to local lane on transient Redis error.
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.inUse[key] >= limit {
		return "", false
	}
	m.inUse[key]++
	return "local", true
}

func (m *LaneManager) releaseOne(key, tok string) {
	if m.kv != nil && tok != "" && tok != "local" {
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		_ = m.kv.ReleaseLane(ctx, "rg:lane:"+key, tok)
		cancel()
		return
	}
	m.mu.Lock()
	if m.inUse[key] > 1 {
		m.inUse[key]--
	} else {
		delete(m.inUse, key)
	}
	m.mu.Unlock()
}
