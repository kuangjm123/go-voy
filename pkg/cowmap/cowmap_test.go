package cowmap

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

func TestCOWMapStructuralSharingAndImmutability(t *testing.T) {
	m0 := New[int](64)
	initData := make(map[string]int, 1000)
	for i := 0; i < 1000; i++ {
		initData[fmt.Sprintf("k-%04d", i)] = i
	}
	m1 := m0.Apply(initData, nil)
	if m1.Len() != 1000 {
		t.Fatalf("expected len 1000, got %d", m1.Len())
	}

	// Single key update must share at least 63 of 64 buckets.
	m2 := m1.Apply(map[string]int{"k-0001": 99999}, nil)
	if v, ok := m2.Get("k-0001"); !ok || v != 99999 {
		t.Fatalf("expected updated value 99999, got %d (ok=%v)", v, ok)
	}
	// Original snapshot must remain untouched.
	if v, ok := m1.Get("k-0001"); !ok || v != 1 {
		t.Fatalf("original map mutated: got %d (ok=%v)", v, ok)
	}
	shared := 0
	for i := range m1.buckets {
		if m1.buckets[i] == m2.buckets[i] {
			shared++
		}
	}
	if shared != 63 {
		t.Fatalf("expected 63 shared buckets out of 64, got %d", shared)
	}

	// Deleting a missing key should be a zero-copy no-op.
	m3 := m2.Apply(nil, []string{"does-not-exist"})
	if m3 != m2 {
		t.Fatalf("expected no-op delete to return exact same pointer")
	}

	// Delete existing key.
	m4 := m2.Apply(nil, []string{"k-0001"})
	if m4.Len() != 999 {
		t.Fatalf("expected len 999 after delete, got %d", m4.Len())
	}
	if _, ok := m4.Get("k-0001"); ok {
		t.Fatalf("expected k-0001 deleted")
	}
	if v, ok := m2.Get("k-0001"); !ok || v != 99999 {
		t.Fatalf("m2 mutated by m4 delete: got %d (ok=%v)", v, ok)
	}
}

func TestCOWMapConcurrentReadsAndAtomicSwap(t *testing.T) {
	var ptr atomic.Pointer[Map[int]]
	ptr.Store(New[int](64))

	const writers = 1
	const readers = 8
	const updates = 200

	var wg sync.WaitGroup
	done := make(chan struct{})

	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
					cur := ptr.Load()
					n := cur.Len()
					if n > 0 {
						// Every present snapshot must have coherent pair keys.
						a, okA := cur.Get("pair-a")
						b, okB := cur.Get("pair-b")
						if okA != okB || (okA && a != b) {
							t.Errorf("inconsistent snapshot: pair-a=(%d,%v) pair-b=(%d,%v)", a, okA, b, okB)
							return
						}
					}
				}
			}
		}()
	}

	for w := 0; w < writers; w++ {
		for i := 1; i <= updates; i++ {
			cur := ptr.Load()
			next := cur.Apply(map[string]int{
				"pair-a": i,
				"pair-b": i,
				fmt.Sprintf("item-%d", i%50): i,
			}, nil)
			ptr.Store(next)
		}
	}
	close(done)
	wg.Wait()
}
