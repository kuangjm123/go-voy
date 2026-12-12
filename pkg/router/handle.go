package router

import "sync/atomic"

// ProviderHandle holds an atomically swappable *Provider. Dynamic RDS updates
// swap a newly compiled Provider into the handle without tearing down active
// listeners or interrupting requests that already captured an earlier snapshot.
type ProviderHandle struct {
	current atomic.Pointer[Provider]
}

// NewProviderHandle creates a handle initialized with initial (which may be nil
// while dynamic RDS is warming).
func NewProviderHandle(initial *Provider) *ProviderHandle {
	h := &ProviderHandle{}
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

// Swap atomically installs a new route provider snapshot.
func (h *ProviderHandle) Swap(next *Provider) {
	h.current.Store(next)
}
