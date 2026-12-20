package router

import (
	"sync"
	"sync/atomic"
)

// ProviderHandle holds an atomically swappable *Provider. Dynamic RDS updates
// swap a newly compiled Provider into the handle without tearing down active
// listeners or interrupting requests that already captured an earlier snapshot.
type ProviderHandle struct {
	current atomic.Pointer[Provider]

	notifyMu sync.Mutex
	notifyCh chan struct{}
}

// NewProviderHandle creates a handle initialized with initial (which may be nil
// while dynamic RDS is warming).
func NewProviderHandle(initial *Provider) *ProviderHandle {
	h := &ProviderHandle{
		notifyCh: make(chan struct{}),
	}
	if initial != nil {
		h.current.Store(initial)
	}
	return h
}

// Get returns the current route provider snapshot, or nil if still warming.
func (h *ProviderHandle) Get() *Provider {
	if h == nil {
		return nil
	}
	return h.current.Load()
}

// Changed returns a channel closed the next time Swap installs a new route
// provider snapshot. Acquire BEFORE Get() to avoid missing updates.
func (h *ProviderHandle) Changed() <-chan struct{} {
	if h == nil {
		return nil
	}
	h.notifyMu.Lock()
	if h.notifyCh == nil {
		h.notifyCh = make(chan struct{})
	}
	ch := h.notifyCh
	h.notifyMu.Unlock()
	return ch
}

// Swap atomically installs a new route provider snapshot and wakes any waiters.
func (h *ProviderHandle) Swap(next *Provider) {
	h.current.Store(next)
	h.notifyMu.Lock()
	if h.notifyCh != nil {
		close(h.notifyCh)
	}
	h.notifyCh = make(chan struct{})
	h.notifyMu.Unlock()
}
