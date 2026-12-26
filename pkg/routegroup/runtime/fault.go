package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

// FailureKind is the normalized semantic category of an upstream failure.
type FailureKind string

const (
	FailNone       FailureKind = ""
	FailAuth       FailureKind = "fail_auth"
	FailRestricted FailureKind = "fail_restricted"
	FailSuspended  FailureKind = "fail_suspended"
	FailCredit     FailureKind = "fail_credit"
	FailQuota      FailureKind = "fail_quota"
	FailRate       FailureKind = "fail_rate"
	FailOverloaded FailureKind = "fail_overloaded"
	FailUnreached  FailureKind = "fail_unreached"
	FailModelLack  FailureKind = "fail_model_lack"
	FailSafety     FailureKind = "fail_safety"
	FailOther      FailureKind = "fail_other"
)

// creditLadder defines escalating rest durations for billing/insufficient-credit errors (30m -> 1w).
var creditLadder = []time.Duration{
	30 * time.Minute,
	1 * time.Hour,
	2 * time.Hour,
	4 * time.Hour,
	8 * time.Hour,
	24 * time.Hour,
	72 * time.Hour,
	168 * time.Hour,
}

// ClassifyFailure normalizes HTTP status codes, upstream response body snippets,
// and transport errors into a semantic FailureKind.
func ClassifyFailure(statusCode int, body []byte, err error) FailureKind {
	if err != nil {
		var ne net.Error
		if errors.As(err, &ne) || errors.Is(err, context.DeadlineExceeded) {
			return FailUnreached
		}
		lowerErr := strings.ToLower(err.Error())
		if strings.Contains(lowerErr, "connection refused") || strings.Contains(lowerErr, "no such host") || strings.Contains(lowerErr, "eof") || strings.Contains(lowerErr, "timeout") {
			return FailUnreached
		}
	}

	low := strings.ToLower(string(body))

	// Content safety / moderation refusal (must NOT rest account, and breaks even strict affinity).
	if strings.Contains(low, "content_policy_violation") || strings.Contains(low, "safety") && strings.Contains(low, "blocked") {
		return FailSafety
	}
	// Missing/unsupported model on this channel (model-scoped rest, not account-scoped).
	if statusCode == 404 || (statusCode == 400 && (strings.Contains(low, "model_not_found") || strings.Contains(low, "does not exist") || strings.Contains(low, "not supported"))) {
		if strings.Contains(low, "model") {
			return FailModelLack
		}
	}
	// Credit / billing exhaustion.
	if statusCode == 402 || strings.Contains(low, "insufficient_quota") || strings.Contains(low, "insufficient balance") ||
		strings.Contains(low, "credit balance is too low") || strings.Contains(low, "billing") && strings.Contains(low, "exhaust") ||
		strings.Contains(low, "out of credits") || strings.Contains(low, "overdue") {
		return FailCredit
	}
	// Auth / invalid key / signed out.
	if statusCode == 401 || strings.Contains(low, "invalid_api_key") || strings.Contains(low, "authentication_error") || strings.Contains(low, "unauthorized") {
		return FailAuth
	}
	// Account suspended / restricted / banned.
	if strings.Contains(low, "account suspended") || strings.Contains(low, "subscription suspended") {
		return FailSuspended
	}
	if statusCode == 403 && (strings.Contains(low, "restricted") || strings.Contains(low, "banned") || strings.Contains(low, "disabled")) {
		return FailRestricted
	}
	// Quota exhausted (window limit).
	if (statusCode == 429 || statusCode == 403) && (strings.Contains(low, "quota exceeded") || strings.Contains(low, "daily limit") || strings.Contains(low, "weekly limit") || strings.Contains(low, "usage limit")) {
		return FailQuota
	}
	// Rate limited (429).
	if statusCode == 429 || strings.Contains(low, "rate_limit") || strings.Contains(low, "too many requests") {
		return FailRate
	}
	// Overloaded (529 / 503 overload).
	if statusCode == 529 || strings.Contains(low, "overloaded") || strings.Contains(low, "capacity") {
		return FailOverloaded
	}
	if statusCode >= 500 || statusCode == 408 {
		return FailOther
	}
	if statusCode >= 400 {
		return FailOther
	}
	return FailNone
}

// ParseRetryAfter parses an HTTP Retry-After header (seconds or HTTP-date).
func ParseRetryAfter(val string, now time.Time) time.Duration {
	val = strings.TrimSpace(val)
	if val == "" {
		return 0
	}
	if secs, err := strconv.Atoi(val); err == nil && secs > 0 {
		return time.Duration(secs) * time.Second
	}
	if t, err := time.Parse(time.RFC1123, val); err == nil {
		if d := t.Sub(now); d > 0 {
			return d
		}
	}
	return 0
}

// RestEntry tracks one active cooldown/rest record.
type RestEntry struct {
	Until      time.Time   `json:"until"`
	Kind       FailureKind `json:"kind"`
	Reason     string      `json:"reason,omitempty"`
	Strikes    int         `json:"strikes,omitempty"`
	Persistent bool        `json:"persistent,omitempty"`
	SignedOut  bool        `json:"signed_out,omitempty"`
	ModelLack  bool        `json:"model_lack,omitempty"`
}

// RestTracker manages account-level (restKey) and model-level (restID) rest states,
// creditLadder escalation, long-term JSON/Redis persistence, and anti-avalanche
// poison-request protection.
type RestTracker struct {
	mu            sync.RWMutex
	entries       map[string]RestEntry
	providerOKAt  map[string]time.Time // last successful response per provider (for anti-avalanche)
	persistPath   string
	kv            SharedKV
	now           func() time.Time
	onRestExpired func()
}

// NewRestTracker constructs a RestTracker with optional JSON persistence path and SharedKV.
func NewRestTracker(persistPath string, kv SharedKV) *RestTracker {
	rt := &RestTracker{
		entries:      make(map[string]RestEntry),
		providerOKAt: make(map[string]time.Time),
		persistPath:  persistPath,
		kv:           kv,
		now:          time.Now,
	}
	if persistPath != "" {
		var loaded map[string]RestEntry
		if err := readJSONFile(persistPath, &loaded); err == nil {
			now := rt.now()
			for k, v := range loaded {
				if v.Until.After(now) || v.SignedOut {
					rt.entries[k] = v
				}
			}
		}
	}
	return rt
}

// RestKey returns the account/credential-level rest key.
func RestKey(provider, credentialID string) string {
	return "acct:" + strings.ToLower(strings.TrimSpace(provider)) + "/" + strings.TrimSpace(credentialID)
}

// RestID returns the model-scoped rest key (isolates single-model cooldowns on relays).
func RestID(provider, credentialID, model string) string {
	return "model:" + strings.ToLower(strings.TrimSpace(provider)) + "/" + strings.TrimSpace(credentialID) + "/" + strings.ToLower(strings.TrimSpace(model))
}

// RecordSuccess marks a provider as healthy and clears transient failure strikes on the seat.
func (r *RestTracker) RecordSuccess(provider, credentialID, model string) {
	if r == nil {
		return
	}
	now := r.now()
	ak := RestKey(provider, credentialID)
	mk := RestID(provider, credentialID, model)
	r.mu.Lock()
	r.providerOKAt[strings.ToLower(strings.TrimSpace(provider))] = now
	delete(r.entries, ak)
	delete(r.entries, mk)
	kv := r.kv
	r.mu.Unlock()
	if kv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		_ = kv.Delete(ctx, "rg:rest:"+ak)
		_ = kv.Delete(ctx, "rg:rest:"+mk)
		cancel()
	}
}

// ProviderRecentlyHealthy reports whether provider served a healthy response within window.
func (r *RestTracker) ProviderRecentlyHealthy(provider string, window time.Duration) bool {
	if r == nil {
		return false
	}
	r.mu.RLock()
	last := r.providerOKAt[strings.ToLower(strings.TrimSpace(provider))]
	r.mu.RUnlock()
	return !last.IsZero() && r.now().Sub(last) <= window
}

// RestOnFailure applies differentiated rest duration based on FailureKind and returns the rest entry + key used.
func (r *RestTracker) RestOnFailure(provider, credentialID, model string, kind FailureKind, retryAfter time.Duration, reason string) (string, RestEntry) {
	if r == nil || kind == FailNone || kind == FailSafety {
		return "", RestEntry{}
	}
	now := r.now()
	modelScoped := kind == FailModelLack || (kind == FailRate && strings.Contains(strings.ToLower(reason), "model"))
	key := RestKey(provider, credentialID)
	if modelScoped {
		key = RestID(provider, credentialID, model)
	}

	r.mu.Lock()
	prev := r.entries[key]
	strikes := prev.Strikes + 1
	var dur time.Duration
	persistent := false
	signedOut := false
	modelLack := false

	switch kind {
	case FailAuth:
		dur = 24 * time.Hour
		persistent = true
		signedOut = true
	case FailRestricted, FailSuspended:
		dur = 12 * time.Hour
		persistent = true
	case FailCredit:
		idx := strikes - 1
		if idx >= len(creditLadder) {
			idx = len(creditLadder) - 1
		}
		dur = creditLadder[idx]
		persistent = true
	case FailQuota:
		if retryAfter > 0 {
			dur = retryAfter
		} else {
			dur = 1 * time.Hour
		}
		persistent = true
	case FailModelLack:
		dur = 6 * time.Hour
		persistent = true
		modelLack = true
	case FailRate:
		if retryAfter > 0 {
			dur = retryAfter
		} else {
			dur = 30 * time.Second
		}
	case FailOverloaded:
		dur = minDuration(time.Duration(1<<minInt(strikes-1, 4))*15*time.Second, 5*time.Minute)
	case FailUnreached:
		dur = minDuration(time.Duration(1<<minInt(strikes-1, 4))*30*time.Second, 10*time.Minute)
	default: // FailOther
		dur = minDuration(time.Duration(1<<minInt(strikes-1, 4))*time.Minute, 15*time.Minute)
	}

	entry := RestEntry{
		Until:      now.Add(dur),
		Kind:       kind,
		Reason:     reason,
		Strikes:    strikes,
		Persistent: persistent,
		SignedOut:  signedOut,
		ModelLack:  modelLack,
	}
	r.entries[key] = entry
	kv := r.kv
	persistPath := r.persistPath
	r.mu.Unlock()

	if persistent && persistPath != "" {
		r.persistLongTerm()
	}
	if kv != nil {
		if raw, err := json.Marshal(entry); err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
			_ = kv.Set(ctx, "rg:rest:"+key, string(raw), dur)
			cancel()
		}
	}
	return key, entry
}

// ClearKey removes a rest entry (e.g. when anti-avalanche rolls back an innocent seat rest).
func (r *RestTracker) ClearKey(key string) {
	if r == nil || key == "" {
		return
	}
	r.mu.Lock()
	delete(r.entries, key)
	kv := r.kv
	r.mu.Unlock()
	if kv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		_ = kv.Delete(ctx, "rg:rest:"+key)
		cancel()
	}
}

// Check inspects both account-level and model-level rest states for a candidate.
func (r *RestTracker) Check(provider, credentialID, model string) (RestEntry, bool) {
	if r == nil {
		return RestEntry{}, false
	}
	if e, ok := r.lookupKey(RestKey(provider, credentialID)); ok {
		return e, true
	}
	if e, ok := r.lookupKey(RestID(provider, credentialID, model)); ok {
		return e, true
	}
	return RestEntry{}, false
}

func (r *RestTracker) lookupKey(key string) (RestEntry, bool) {
	now := r.now()
	r.mu.RLock()
	e, ok := r.entries[key]
	kv := r.kv
	r.mu.RUnlock()
	if ok {
		if e.SignedOut || now.Before(e.Until) {
			return e, true
		}
		r.mu.Lock()
		if cur, still := r.entries[key]; still && !cur.SignedOut && !r.now().Before(cur.Until) {
			delete(r.entries, key)
		}
		r.mu.Unlock()
	}
	if kv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		raw, found, err := kv.Get(ctx, "rg:rest:"+key)
		cancel()
		if err == nil && found && raw != "" {
			var remote RestEntry
			if json.Unmarshal([]byte(raw), &remote) == nil && (remote.SignedOut || now.Before(remote.Until)) {
				r.mu.Lock()
				r.entries[key] = remote
				r.mu.Unlock()
				return remote, true
			}
		}
	}
	return RestEntry{}, false
}

func (r *RestTracker) persistLongTerm() {
	r.mu.RLock()
	out := make(map[string]RestEntry)
	now := r.now()
	for k, v := range r.entries {
		if v.Persistent && (v.SignedOut || v.Until.After(now)) {
			out[k] = v
		}
	}
	path := r.persistPath
	r.mu.RUnlock()
	_ = writeJSONAtomic(path, out)
}

// PoisonDetector detects toxic requests (identical 403/5xx error text on 2 different
// accounts while the provider was recently healthy) so a bad request stops scanning
// and rolls back innocent account rests.
type PoisonDetector struct {
	provider   string
	firstKey   string
	firstRest  string
	firstCode  int
	firstSig   string
	triggered  bool
}

// Observe returns (isPoison, firstRestKeyToUndo).
func (p *PoisonDetector) Observe(provider, seatKey, restKey string, statusCode int, body []byte, providerHealthy bool) (bool, string) {
	if statusCode != 403 && statusCode < 500 {
		return false, ""
	}
	sig := normalizeErrorSignature(body)
	if sig == "" {
		return false, ""
	}
	if p.firstKey == "" {
		p.provider = provider
		p.firstKey = seatKey
		p.firstRest = restKey
		p.firstCode = statusCode
		p.firstSig = sig
		return false, ""
	}
	if p.provider == provider && p.firstKey != seatKey && p.firstCode == statusCode && p.firstSig == sig && providerHealthy {
		p.triggered = true
		return true, p.firstRest
	}
	return false, ""
}

func normalizeErrorSignature(body []byte) string {
	s := strings.TrimSpace(strings.ToLower(string(body)))
	if len(s) > 256 {
		s = s[:256]
	}
	return s
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
