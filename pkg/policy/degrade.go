package policy

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"go-voy/pkg/aigw"
	"go-voy/pkg/stats"
)

const (
	retryQueueCapacity = 1024
	defaultMaxRetries  = 5
)

type retryTask struct {
	name     string
	fn       func(ctx context.Context) error
	attempts int
	maxTries int
	backoff  time.Duration
}

// compensationQueue runs bounded, idempotent async retries with exponential
// backoff whenever Stage 2 compensation rollback, finalize(), or overdraft
// backfill hits a transient Redis timeout/error.
type compensationQueue struct {
	ch       chan retryTask
	stopCh   chan struct{}
	wg       sync.WaitGroup
	closed   atomic.Bool
	baseWait time.Duration
	scope    *stats.Scope
}

func newCompensationQueue(baseWait time.Duration, scope *stats.Scope) *compensationQueue {
	if baseWait <= 0 {
		baseWait = 50 * time.Millisecond
	}
	q := &compensationQueue{
		ch:       make(chan retryTask, retryQueueCapacity),
		stopCh:   make(chan struct{}),
		baseWait: baseWait,
		scope:    scope,
	}
	q.wg.Add(1)
	go q.run()
	return q
}

func (q *compensationQueue) Enqueue(name string, maxTries int, fn func(ctx context.Context) error) bool {
	if q == nil || q.closed.Load() || fn == nil {
		return false
	}
	if maxTries <= 0 {
		maxTries = defaultMaxRetries
	}
	t := retryTask{
		name:     name,
		fn:       fn,
		maxTries: maxTries,
		backoff:  q.baseWait,
	}
	select {
	case q.ch <- t:
		if q.scope != nil {
			q.scope.Counter("compensation_enqueued_total").Inc()
		}
		return true
	default:
		if q.scope != nil {
			q.scope.Counter("compensation_dropped_total").Inc()
		}
		return false
	}
}

func (q *compensationQueue) run() {
	defer q.wg.Done()
	for {
		select {
		case <-q.stopCh:
			return
		case task := <-q.ch:
			q.execute(task)
		}
	}
}

func (q *compensationQueue) execute(task retryTask) {
	wait := task.backoff
	for attempt := 1; attempt <= task.maxTries; attempt++ {
		if attempt > 1 || wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-q.stopCh:
				timer.Stop()
				return
			case <-timer.C:
			}
			wait *= 2
			if wait > 2*time.Second {
				wait = 2 * time.Second
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		err := task.fn(ctx)
		cancel()
		if err == nil {
			if q.scope != nil {
				q.scope.Counter("compensation_retry_success_total").Inc()
			}
			return
		}
	}
	if q.scope != nil {
		q.scope.Counter("compensation_retry_failed_total").Inc()
	}
}

func (q *compensationQueue) Close() {
	if q == nil {
		return
	}
	if q.closed.CompareAndSwap(false, true) {
		close(q.stopCh)
		q.wg.Wait()
	}
}

// localOverdraftTracker enforces per-node bounded local quota overdraft during
// Redis outages: perNodeCap = ceil(total_overdraft_budget / max(1, active_nodes)).
type localOverdraftTracker struct {
	mu      sync.Mutex
	used    map[string]int64
	pending map[string]int64 // settled overdraft awaiting Redis backfill
}

func newLocalOverdraftTracker() *localOverdraftTracker {
	return &localOverdraftTracker{
		used:    make(map[string]int64),
		pending: make(map[string]int64),
	}
}

// Reserve attempts to allocate est from the node's bounded overdraft slice for ledgerKey.
func (o *localOverdraftTracker) Reserve(ledgerKey string, est int64, perNodeBudget int64) bool {
	if o == nil || perNodeBudget <= 0 || est < 0 {
		return false
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	cur := o.used[ledgerKey]
	if cur+est > perNodeBudget {
		return false
	}
	o.used[ledgerKey] = cur + est
	return true
}

// Release refunds an unused local overdraft reservation.
func (o *localOverdraftTracker) Release(ledgerKey string, est int64) {
	if o == nil || est <= 0 {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	next := o.used[ledgerKey] - est
	if next <= 0 {
		delete(o.used, ledgerKey)
	} else {
		o.used[ledgerKey] = next
	}
}

// Settle adjusts local overdraft from estimated to actual and records pending backfill.
func (o *localOverdraftTracker) Settle(ledgerKey string, est, actual int64) {
	if o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	next := o.used[ledgerKey] + (actual - est)
	if next <= 0 {
		delete(o.used, ledgerKey)
	} else {
		o.used[ledgerKey] = next
	}
	if actual > 0 {
		o.pending[ledgerKey] += actual
	}
}

// MarkBackfilled reduces local overdraft usage once Redis has accepted the backfilled amount.
func (o *localOverdraftTracker) MarkBackfilled(ledgerKey string, amount int64) {
	if o == nil || amount <= 0 {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if cur := o.pending[ledgerKey] - amount; cur <= 0 {
		delete(o.pending, ledgerKey)
	} else {
		o.pending[ledgerKey] = cur
	}
	if cur := o.used[ledgerKey] - amount; cur <= 0 {
		delete(o.used, ledgerKey)
	} else {
		o.used[ledgerKey] = cur
	}
}

// Used returns current local overdraft usage for ledgerKey (for diagnostics/tests).
func (o *localOverdraftTracker) Used(ledgerKey string) int64 {
	if o == nil {
		return 0
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.used[ledgerKey]
}

// scaleByActiveNodes computes ceil(limit / max(1, activeNodes)) with a minimum of 1.
func scaleByActiveNodes(limit uint64, activeNodes int) uint64 {
	if limit == 0 {
		return 0
	}
	if activeNodes <= 1 {
		return limit
	}
	n := uint64(activeNodes)
	scaled := (limit + n - 1) / n
	if scaled < 1 {
		scaled = 1
	}
	return scaled
}

func scaledRateLimitPolicies(pols []*aigw.RateLimitPolicy, activeNodes int) []*aigw.RateLimitPolicy {
	out := make([]*aigw.RateLimitPolicy, 0, len(pols))
	for _, p := range pols {
		if p == nil {
			continue
		}
		cp := *p
		if p.QPM != nil {
			v := scaleByActiveNodes(*p.QPM, activeNodes)
			cp.QPM = &v
		}
		if p.Burst != nil {
			v := scaleByActiveNodes(*p.Burst, activeNodes)
			cp.Burst = &v
		}
		if p.TPM != nil {
			v := scaleByActiveNodes(*p.TPM, activeNodes)
			cp.TPM = &v
		}
		if p.Concurrency != nil {
			v := uint32(scaleByActiveNodes(uint64(*p.Concurrency), activeNodes))
			cp.Concurrency = &v
		}
		out = append(out, &cp)
	}
	return out
}

// minOverdraftBudgetPerNode returns the minimum per-node overdraft budget across
// all ENFORCE quota policies on a ledger, or (0, false) if any ENFORCE policy
// does not opt in to allow_bounded_overdraft_on_failure.
func minOverdraftBudgetPerNode(pols []*aigw.QuotaPolicy, activeNodes int) (int64, bool) {
	var minBudget uint64
	hasEnforce := false
	for _, p := range pols {
		if p == nil || p.IsShadow() {
			continue
		}
		hasEnforce = true
		if !p.AllowBoundedOverdraftOnFailure || p.TotalOverdraftBudget == nil || *p.TotalOverdraftBudget == 0 {
			return 0, false
		}
		perNode := scaleByActiveNodes(*p.TotalOverdraftBudget, activeNodes)
		if minBudget == 0 || perNode < minBudget {
			minBudget = perNode
		}
	}
	if !hasEnforce {
		return 0, false
	}
	return int64(minBudget), true
}

// luaBackfillQuota atomically adds backfilled local-overdraft usage to a Redis ledger.
const luaBackfillQuota = `
-- AIGW_QUOTA_BACKFILL
local amt = tonumber(ARGV[1])
if not amt or amt <= 0 then return 0 end
redis.call('INCRBY', KEYS[1], amt)
if redis.call('TTL', KEYS[1]) < 0 then
  redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2]))
end
return 1
`

func (r *redisBackend) backfillQuota(ctx context.Context, ledgerKey string, amount int64, ttlSec int64) error {
	if r == nil || r.client == nil || ledgerKey == "" || amount <= 0 {
		return nil
	}
	if ttlSec < 3600 {
		ttlSec = 3600
	}
	_, err := r.client.Eval(ctx, luaBackfillQuota, []string{ledgerKey},
		strconv.FormatInt(amount, 10),
		strconv.FormatInt(ttlSec, 10),
	)
	return err
}
