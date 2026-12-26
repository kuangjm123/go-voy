package routes

import "strings"

const peekPrefix = "\x00peek\x00"

// Peek marks a pool name as read-only so stateful strategies (Rotate, Drain,
// PaceDrain, Fastest, Weighted) compute the exact next order without mutating
// any internal counters or locks.
func Peek(pool string) string {
	if strings.HasPrefix(pool, peekPrefix) {
		return pool
	}
	return peekPrefix + pool
}

// IsPeek reports whether pool is a side-effect-free peek query.
func IsPeek(pool string) bool {
	return strings.HasPrefix(pool, peekPrefix)
}

// Unpeek returns the underlying pool name with any peek marker removed.
func Unpeek(pool string) string {
	return strings.TrimPrefix(pool, peekPrefix)
}
