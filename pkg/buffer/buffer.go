// Package buffer provides the minimal byte buffer abstraction used by
// network filters and HTTP codecs.
//
// It intentionally mirrors the small subset of Envoy's Buffer::Instance that
// the data path needs today. A future version can add watermarks and slice
// based zero-copy semantics without changing filter call sites.
package buffer

// Buffer is a growable byte buffer owned by a single filter invocation.
type Buffer struct {
	b []byte
}

// New returns an empty buffer.
func New() *Buffer { return &Buffer{} }

// FromBytes wraps b without copying. The caller must not reuse b afterwards.
func FromBytes(b []byte) *Buffer { return &Buffer{b: b} }

// Write appends p to the buffer.
func (b *Buffer) Write(p []byte) (int, error) {
	b.b = append(b.b, p...)
	return len(p), nil
}

// WriteString appends s to the buffer.
func (b *Buffer) WriteString(s string) {
	b.b = append(b.b, s...)
}

// Bytes returns the current contents. The slice is valid until the next write.
func (b *Buffer) Bytes() []byte { return b.b }

// Len returns the number of buffered bytes.
func (b *Buffer) Len() int { return len(b.b) }

// Drain removes the first n bytes and returns them.
func (b *Buffer) Drain(n int) []byte {
	if n <= 0 {
		return nil
	}
	if n > len(b.b) {
		n = len(b.b)
	}
	out := b.b[:n]
	b.b = b.b[n:]
	return out
}

// Reset drops all buffered data.
func (b *Buffer) Reset() { b.b = b.b[:0] }
