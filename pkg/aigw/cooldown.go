package aigw

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// DistributedCooldown is an optional shared backend (e.g. Redis) that propagates
// provider cooldowns across multiple go-voy gateway replicas.
type DistributedCooldown interface {
	Mark(ctx context.Context, key string, ttl time.Duration) error
	IsCooling(ctx context.Context, key string) (bool, time.Duration, error)
}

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
	dist    DistributedCooldown
}

// SetDistributedStore attaches an optional shared cooldown backend (such as Redis).
func (c *CooldownTracker) SetDistributedStore(d DistributedCooldown) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.dist = d
	c.mu.Unlock()
}

func formatCooldownKey(k cooldownKey) string {
	return fmt.Sprintf("%d:%s:%s", k.scope, k.a, k.b)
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
	dist := c.dist
	c.mu.Unlock()
	if dist != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		_ = dist.Mark(ctx, formatCooldownKey(key), d)
		cancel()
	}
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
	dist := c.dist
	c.mu.RUnlock()
	if ok {
		if now.Before(until) {
			return true
		}
		c.mu.Lock()
		if cur, still := c.entries[key]; still && !c.now().Before(cur) {
			delete(c.entries, key)
		}
		c.mu.Unlock()
	}
	if dist != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		cooling, rem, err := dist.IsCooling(ctx, formatCooldownKey(key))
		cancel()
		if err == nil && cooling && rem > 0 {
			c.mu.Lock()
			c.entries[key] = now.Add(rem)
			c.mu.Unlock()
			return true
		}
	}
	return false
}
