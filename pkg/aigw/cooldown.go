package aigw

import (
	"sync"
	"time"
)

type cooldownKey struct {
	scope CooldownScope
	a     string
	b     string
}

// CooldownTracker tracks temporary cooldowns (e.g. after 429) at the
// configured CooldownScope without mutating network-level Host.Healthy().
type CooldownTracker struct {
	mu      sync.RWMutex
	entries map[cooldownKey]time.Time
	now     func() time.Time
}

// NewCooldownTracker creates a CooldownTracker.
func NewCooldownTracker() *CooldownTracker {
	return &CooldownTracker{
		entries: make(map[cooldownKey]time.Time),
		now:     time.Now,
	}
}

func makeCooldownKey(scope CooldownScope, provider, cred, model string) cooldownKey {
	switch scope {
	case CooldownProvider:
		return cooldownKey{scope: scope, a: provider}
	case CooldownCredential:
		return cooldownKey{scope: scope, a: cred}
	case CooldownModel:
		return cooldownKey{scope: scope, a: provider, b: model}
	case CooldownProviderCredential:
		fallthrough
	default:
		return cooldownKey{scope: CooldownProviderCredential, a: provider, b: cred}
	}
}

// Mark places the scoped target into cooldown for duration d.
func (c *CooldownTracker) Mark(scope CooldownScope, provider, cred, model string, d time.Duration) {
	if c == nil || d <= 0 {
		return
	}
	key := makeCooldownKey(scope, provider, cred, model)
	until := c.now().Add(d)
	c.mu.Lock()
	if existing, ok := c.entries[key]; !ok || until.After(existing) {
		c.entries[key] = until
	}
	c.mu.Unlock()
}

// IsCooling reports whether the scoped key is currently in cooldown.
func (c *CooldownTracker) IsCooling(scope CooldownScope, provider, cred, model string) bool {
	if c == nil {
		return false
	}
	key := makeCooldownKey(scope, provider, cred, model)
	now := c.now()
	c.mu.RLock()
	until, ok := c.entries[key]
	c.mu.RUnlock()
	if !ok {
		return false
	}
	if !now.Before(until) {
		c.mu.Lock()
		if cur, still := c.entries[key]; still && !c.now().Before(cur) {
			delete(c.entries, key)
		}
		c.mu.Unlock()
		return false
	}
	return true
}
