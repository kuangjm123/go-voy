package policy

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"go-voy/pkg/aigw"
	"go-voy/pkg/stats"
)

const (
	defaultReceiptTTLSec         int64 = 3600 // 1h for in-flight RESERVED receipts
	defaultTerminalReceiptTTLSec int64 = 300  // 5m after terminal SETTLED/RELEASED/UNKNOWN
)

type redisBackend struct {
	client                *respClient
	instanceID            string
	seq                   atomic.Uint64
	now                   func() time.Time
	receiptTTLSec         int64
	terminalReceiptTTLSec int64
	receiptMissingScope   *stats.Scope
}

func newRedisBackend(cfg respConfig) (*redisBackend, error) {
	cli, err := newRESPClient(cfg)
	if err != nil {
		return nil, err
	}
	var rb [8]byte
	_, _ = rand.Read(rb[:])
	return &redisBackend{
		client:                cli,
		instanceID:            hex.EncodeToString(rb[:]),
		now:                   time.Now,
		receiptTTLSec:         defaultReceiptTTLSec,
		terminalReceiptTTLSec: defaultTerminalReceiptTTLSec,
	}, nil
}

func (r *redisBackend) resTTL() string {
	sec := r.receiptTTLSec
	if sec <= 0 {
		sec = defaultReceiptTTLSec
	}
	return strconv.FormatInt(sec, 10)
}

func (r *redisBackend) termResTTL() string {
	sec := r.terminalReceiptTTLSec
	if sec <= 0 {
		sec = defaultTerminalReceiptTTLSec
	}
	return strconv.FormatInt(sec, 10)
}

func (r *redisBackend) Close() error {
	if r == nil || r.client == nil {
		return nil
	}
	return r.client.Close()
}

func (r *redisBackend) checkGCRA(ctx context.Context, req GCRACheckRequest) (*GCRAResult, error) {
	pol := req.Policy
	qpm := *pol.QPM
	burst := pol.EffectiveBurst()
	key := GCRABucketKey(req.Layer, req.Subject, req.ModelBucket, pol.Name)
	nowMs := r.now().UnixMilli()
	isShadow := "0"
	if pol.IsShadow() {
		isShadow = "1"
	}
	val, err := r.client.Eval(ctx, luaCheckGCRA, []string{key},
		strconv.FormatInt(nowMs, 10),
		strconv.FormatUint(qpm, 10),
		strconv.FormatUint(burst, 10),
		isShadow,
	)
	if err != nil {
		return nil, err
	}
	arr, ok := val.([]any)
	if !ok || len(arr) < 5 {
		return nil, fmt.Errorf("unexpected luaCheckGCRA reply %T", val)
	}
	return &GCRAResult{
		Allowed:        asInt64(arr[0]) == 1,
		ShadowBreached: asInt64(arr[1]) == 1,
		Limit:          qpm,
		Burst:          burst,
		Remaining:      asInt64(arr[2]),
		ResetAfter:     time.Duration(asInt64(arr[3])) * time.Millisecond,
		RetryAfter:     time.Duration(asInt64(arr[4])) * time.Millisecond,
		Key:            key,
		QPM:            qpm,
		Layer:          req.Layer,
		PolicyName:     pol.Name,
		Backend:        aigw.BackendRedis,
	}, nil
}

func (r *redisBackend) rollbackGCRA(ctx context.Context, res *GCRAResult) error {
	if res == nil || res.Key == "" || res.QPM == 0 {
		return nil
	}
	nowMs := r.now().UnixMilli()
	_, err := r.client.Eval(ctx, luaRollbackGCRA, []string{res.Key},
		strconv.FormatInt(nowMs, 10),
		strconv.FormatUint(res.QPM, 10),
	)
	return err
}

func (r *redisBackend) renewConcurrency(ctx context.Context, lease *ConcurrencyLease) error {
	if lease == nil || lease.Key == "" || lease.Token == "" {
		return nil
	}
	now := r.now()
	ttl := lease.TTL
	if ttl <= 0 {
		ttl = 60 * time.Second
	}
	newExp := now.Add(ttl)
	keyTTLms := (ttl * 2).Milliseconds()
	if keyTTLms < 1000 {
		keyTTLms = 1000
	}
	_, err := r.client.Eval(ctx, luaRenewConcurrency, []string{lease.Key},
		lease.Token,
		strconv.FormatInt(newExp.UnixMilli(), 10),
		strconv.FormatInt(keyTTLms, 10),
	)
	if err == nil {
		lease.ExpiresAt = newExp
	}
	return err
}

type stage2CmdMeta struct {
	kind       string // "conc" | "tpm" | "quota"
	concReq    *ConcurrencyBucketRequest
	tpmReq     *TPMBucketRequest
	quotaReq   *QuotaLedgerRequest
	key        string
	receiptKey string
	token      string
	periodKey  string
	ttl        time.Duration
	now        time.Time
	retryAfter time.Duration
	policiesRL []*aigw.RateLimitPolicy
	policiesQ  []*aigw.QuotaPolicy
}

func (r *redisBackend) buildStage2Cmd(meta *stage2CmdMeta) (evalCmd, error) {
	switch meta.kind {
	case "conc":
		req := meta.concReq
		now := r.now()
		ttl := req.TTL
		if ttl <= 0 {
			ttl = 60 * time.Second
		}
		exp := now.Add(ttl)
		keyTTLms := (ttl * 2).Milliseconds()
		if keyTTLms < 1000 {
			keyTTLms = 1000
		}
		token := fmt.Sprintf("lease-%s-%d-%d", r.instanceID, now.UnixNano(), r.seq.Add(1))
		key := ConcurrencyBucketKey(req.Layer, req.Subject, req.ModelBucket)
		meta.key = key
		meta.token = token
		meta.ttl = ttl
		meta.now = now
		args := make([]string, 0, 5+2*len(meta.policiesRL))
		args = append(args,
			strconv.FormatInt(now.UnixMilli(), 10),
			strconv.FormatInt(exp.UnixMilli(), 10),
			token,
			strconv.FormatInt(keyTTLms, 10),
			strconv.Itoa(len(meta.policiesRL)),
		)
		for _, p := range meta.policiesRL {
			sh := "0"
			if p.IsShadow() {
				sh = "1"
			}
			args = append(args, strconv.FormatUint(uint64(*p.Concurrency), 10), sh)
		}
		return evalCmd{script: luaAcquireConcurrencyMulti, keys: []string{key}, args: args}, nil

	case "tpm":
		req := meta.tpmReq
		now := r.now()
		bucket, retryAfter := MinuteBucket(now)
		cKey := TPMBucketKey(req.Layer, req.Subject, req.ModelBucket, bucket)
		rKey := TPMReceiptKey(req.Layer, req.Subject, req.ModelBucket, req.ReservationID)
		meta.key = cKey
		meta.receiptKey = rKey
		meta.retryAfter = retryAfter
		args := make([]string, 0, 4+2*len(meta.policiesRL))
		args = append(args,
			strconv.FormatInt(req.Estimated, 10),
			"180",
			r.resTTL(),
			strconv.Itoa(len(meta.policiesRL)),
		)
		for _, p := range meta.policiesRL {
			sh := "0"
			if p.IsShadow() {
				sh = "1"
			}
			args = append(args, strconv.FormatUint(*p.TPM, 10), sh)
		}
		return evalCmd{script: luaReserveTPMMulti, keys: []string{cKey, rKey}, args: args}, nil

	case "quota":
		req := meta.quotaReq
		now := req.Now
		if now.IsZero() {
			now = r.now()
		}
		periodKey, ttl, err := QuotaPeriodWindow(req.Period, req.Timezone, now)
		if err != nil {
			return evalCmd{}, err
		}
		cKey := QuotaLedgerKey(req.Layer, req.StableID, req.Unit, req.Currency, req.Period, req.Timezone, periodKey)
		rKey := QuotaReceiptKey(req.Layer, req.StableID, req.ReservationID)
		meta.key = cKey
		meta.receiptKey = rKey
		meta.periodKey = periodKey
		ttlSec := int64(ttl.Seconds())
		if req.Period == aigw.PeriodLifetime {
			ttlSec = 0
		} else if ttlSec < 3600 {
			ttlSec = 3600
		}
		args := make([]string, 0, 4+4*len(meta.policiesQ))
		args = append(args,
			strconv.FormatInt(req.Estimated, 10),
			strconv.FormatInt(ttlSec, 10),
			r.resTTL(),
			strconv.Itoa(len(meta.policiesQ)),
		)
		for _, p := range meta.policiesQ {
			var soft uint64
			if p.SoftLimit != nil {
				soft = *p.SoftLimit
			}
			sh := "0"
			if p.IsShadow() {
				sh = "1"
			}
			args = append(args,
				strconv.FormatUint(p.HardLimit, 10),
				strconv.FormatUint(soft, 10),
				strconv.FormatUint(p.MaxReservation, 10),
				sh,
			)
		}
		return evalCmd{script: luaReserveQuotaMulti, keys: []string{cKey, rKey}, args: args}, nil
	}
	return evalCmd{}, fmt.Errorf("unknown stage2 kind %q", meta.kind)
}

type finalizeCmdMeta struct {
	kind  string // "" | "tpm" | "quota"
	state string // "settled" | "released" | "unknown"
}

func (r *redisBackend) finalizeBatchPipeline(
	ctx context.Context,
	leases []*ConcurrencyLease,
	tpmRes []*TPMReservation,
	quotaRes []*QuotaReservation,
	state QuotaState,
	actualTokens int64,
	actualMicros int64,
) error {
	cmds := make([]evalCmd, 0, len(leases)+len(tpmRes)+len(quotaRes))
	metas := make([]finalizeCmdMeta, 0, len(leases)+len(tpmRes)+len(quotaRes))
	stateLabel := strings.ToLower(string(state))
	for _, l := range leases {
		if l == nil || l.Backend == aigw.BackendLocal || l.Key == "" {
			continue
		}
		cmds = append(cmds, evalCmd{
			script: luaReleaseConcurrency,
			keys:   []string{l.Key},
			args:   []string{l.Token},
		})
		metas = append(metas, finalizeCmdMeta{})
	}
	termTTL := r.termResTTL()
	for _, tr := range tpmRes {
		if tr == nil || tr.Backend == aigw.BackendLocal || tr.CounterKey == "" {
			continue
		}
		switch state {
		case QuotaSettled:
			cmds = append(cmds, evalCmd{
				script: luaSettleTPM,
				keys:   []string{tr.CounterKey, tr.ReceiptKey},
				args:   []string{strconv.FormatInt(actualTokens, 10), termTTL},
			})
			metas = append(metas, finalizeCmdMeta{kind: "tpm", state: stateLabel})
		case QuotaReleased:
			cmds = append(cmds, evalCmd{
				script: luaReleaseTPM,
				keys:   []string{tr.CounterKey, tr.ReceiptKey},
				args:   []string{termTTL},
			})
			metas = append(metas, finalizeCmdMeta{kind: "tpm", state: stateLabel})
		}
	}
	for _, qr := range quotaRes {
		if qr == nil || qr.LocalOverdraft || qr.LedgerKey == "" {
			continue
		}
		switch state {
		case QuotaSettled:
			amt := actualTokens
			if qr.Unit == aigw.UnitMicros {
				amt = actualMicros
			}
			cmds = append(cmds, evalCmd{
				script: luaSettleQuota,
				keys:   []string{qr.LedgerKey, qr.ReceiptKey},
				args:   []string{strconv.FormatInt(amt, 10), termTTL},
			})
			metas = append(metas, finalizeCmdMeta{kind: "quota", state: stateLabel})
		case QuotaReleased:
			cmds = append(cmds, evalCmd{
				script: luaReleaseQuota,
				keys:   []string{qr.LedgerKey, qr.ReceiptKey},
				args:   []string{termTTL},
			})
			metas = append(metas, finalizeCmdMeta{kind: "quota", state: stateLabel})
		case QuotaUnknown:
			cmds = append(cmds, evalCmd{
				script: luaMarkQuotaUnknown,
				keys:   []string{qr.LedgerKey, qr.ReceiptKey},
				args:   []string{termTTL},
			})
			metas = append(metas, finalizeCmdMeta{kind: "quota", state: stateLabel})
		}
	}
	if len(cmds) == 0 {
		return nil
	}
	replies, err := r.client.EvalPipeline(ctx, cmds)
	if err != nil {
		return err
	}
	var firstErr error
	for i, rep := range replies {
		if rep.err != nil {
			if firstErr == nil {
				firstErr = rep.err
			}
			continue
		}
		if i < len(metas) && metas[i].kind != "" && asInt64(rep.val) == -1 && r.receiptMissingScope != nil {
			r.receiptMissingScope.Counter(metas[i].kind + "." + metas[i].state).Inc()
		}
	}
	return firstErr
}

func asInt64(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	default:
		return 0
	}
}
