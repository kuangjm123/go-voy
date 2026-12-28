// Package cowmap provides an immutable, sharded Copy-on-Write map designed for
// atomic.Pointer RCU publishing. Reads are completely lock-free with zero
// allocations; batch writes only shallow-copy the buckets touched by changed
// keys while structurally sharing all untouched buckets.
package cowmap

import (
	"hash/maphash"
)

// Map is an immutable sharded map for string keys. Once constructed or returned
// by Apply, its contents are never mutated, making it safe for concurrent
// lock-free reads from any number of goroutines.
type Map[V any] struct {
	seed    maphash.Seed
	mask    uint64
	buckets []*bucket[V]
	count   int
}

type bucket[V any] struct {
	entries map[string]V
}

// New creates an empty immutable Map with the requested number of buckets
// (rounded up to a power of two; defaults to 1 if buckets <= 1).
func New[V any](buckets int) *Map[V] {
	n := nextPow2(buckets)
	return &Map[V]{
		seed:    maphash.MakeSeed(),
		mask:    uint64(n - 1),
		buckets: make([]*bucket[V], n),
	}
}

// FromMap builds an immutable Map initialized with entries from src.
func FromMap[V any](buckets int, src map[string]V) *Map[V] {
	m := New[V](buckets)
	if len(src) == 0 {
		return m
	}
	return m.Apply(src, nil)
}

// Len returns the total number of entries in the map.
func (m *Map[V]) Len() int {
	if m == nil {
		return 0
	}
	return m.count
}

// Get returns the value for key without acquiring any lock.
func (m *Map[V]) Get(key string) (V, bool) {
	var zero V
	if m == nil || m.count == 0 {
		return zero, false
	}
	idx := m.bucketIndex(key)
	b := m.buckets[idx]
	if b == nil || len(b.entries) == 0 {
		return zero, false
	}
	v, ok := b.entries[key]
	return v, ok
}

// Range iterates over all key-value pairs until fn returns false.
func (m *Map[V]) Range(fn func(key string, val V) bool) {
	if m == nil || m.count == 0 {
		return
	}
	for _, b := range m.buckets {
		if b == nil {
			continue
		}
		for k, v := range b.entries {
			if !fn(k, v) {
				return
			}
		}
	}
}

// ToMap materializes a fresh plain Go map containing all entries. Intended for
// admin/diagnostic views or test compatibility, not the request hot path.
func (m *Map[V]) ToMap() map[string]V {
	if m == nil || m.count == 0 {
		return make(map[string]V)
	}
	out := make(map[string]V, m.count)
	for _, b := range m.buckets {
		if b == nil {
			continue
		}
		for k, v := range b.entries {
			out[k] = v
		}
	}
	return out
}

// Apply returns a new immutable Map with upserts applied and deletes removed
// (if a key appears in both upserts and deletes, deletes wins to match Phase A
// update -> Phase B removal semantics, unless caller omits it from deletes).
//
// If both upserts and deletes are empty, the receiver is returned unchanged with
// zero allocations. Only buckets touched by changed keys are shallow-copied;
// all other buckets share their existing pointers.
func (m *Map[V]) Apply(upserts map[string]V, deletes []string) *Map[V] {
	if len(upserts) == 0 && len(deletes) == 0 {
		if m == nil {
			return New[V](1)
		}
		return m
	}
	if m == nil {
		m = New[V](1)
	}

	type bucketDelta struct {
		upserts map[string]V
		deletes []string
	}
	dirty := make(map[uint64]*bucketDelta)
	for k, v := range upserts {
		idx := m.bucketIndex(k)
		d := dirty[idx]
		if d == nil {
			d = &bucketDelta{upserts: make(map[string]V)}
			dirty[idx] = d
		}
		d.upserts[k] = v
	}
	for _, k := range deletes {
		idx := m.bucketIndex(k)
		d := dirty[idx]
		if d == nil {
			// Skip deleting a key from a nil/missing bucket unless it actually exists.
			if b := m.buckets[idx]; b == nil {
				continue
			} else if _, exists := b.entries[k]; !exists {
				continue
			}
			d = &bucketDelta{}
			dirty[idx] = d
		}
		d.deletes = append(d.deletes, k)
	}
	if len(dirty) == 0 {
		return m
	}

	nextBuckets := make([]*bucket[V], len(m.buckets))
	copy(nextBuckets, m.buckets)
	nextCount := m.count

	for idx, d := range dirty {
		oldB := m.buckets[idx]
		oldLen := 0
		if oldB != nil {
			oldLen = len(oldB.entries)
		}
		// Estimate new bucket capacity tightly so bucket shrinking happens
		// naturally on copy without full-map rehashing stalls.
		estCap := oldLen + len(d.upserts) - len(d.deletes)
		if estCap < 0 {
			estCap = 0
		}
		newEntries := make(map[string]V, estCap)
		if oldB != nil {
			for k, v := range oldB.entries {
				newEntries[k] = v
			}
		}
		for k, v := range d.upserts {
			newEntries[k] = v
		}
		for _, k := range d.deletes {
			delete(newEntries, k)
		}
		nextCount += len(newEntries) - oldLen
		if len(newEntries) == 0 {
			nextBuckets[idx] = nil
		} else {
			nextBuckets[idx] = &bucket[V]{entries: newEntries}
		}
	}

	return &Map[V]{
		seed:    m.seed,
		mask:    m.mask,
		buckets: nextBuckets,
		count:   nextCount,
	}
}

func (m *Map[V]) bucketIndex(key string) uint64 {
	if m.mask == 0 {
		return 0
	}
	return maphash.String(m.seed, key) & m.mask
}

func nextPow2(n int) int {
	if n <= 1 {
		return 1
	}
	p := 1
	for p < n {
		p <<= 1
	}
	return p
}
