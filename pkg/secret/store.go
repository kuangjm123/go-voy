// Package secret provides an immutable, redacted-by-default store for SDS
// secrets (generic API keys, TLS certificates, and validation contexts).
package secret

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
)

// Kind identifies the SDS secret payload category.
type Kind int

const (
	KindGeneric Kind = iota + 1
	KindTLSCertificate
	KindValidationContext
)

// String returns a human-readable kind name.
func (k Kind) String() string {
	switch k {
	case KindGeneric:
		return "GENERIC"
	case KindTLSCertificate:
		return "TLS_CERTIFICATE"
	case KindValidationContext:
		return "VALIDATION_CONTEXT"
	default:
		return "UNKNOWN"
	}
}

// Entry is one validated SDS secret. Raw secret material is never emitted by
// String or JSON marshaling.
type Entry struct {
	Name       string
	Kind       Kind
	Version    string
	Generation uint64
	Generic    []byte
	Cert       tls.Certificate
	RootCAs    *x509.CertPool
	digest     [32]byte
}

// String redacts all secret material.
func (e Entry) String() string {
	return fmt.Sprintf("secret(%s, kind=%s, gen=%d, [REDACTED])", e.Name, e.Kind, e.Generation)
}

// MarshalJSON redacts all secret material.
func (e Entry) MarshalJSON() ([]byte, error) {
	return json.Marshal(RedactedEntry{
		Name:       e.Name,
		Kind:       e.Kind.String(),
		Version:    e.Version,
		Generation: e.Generation,
		Redacted:   true,
	})
}

// RedactedEntry is the admin-safe view of a stored secret.
type RedactedEntry struct {
	Name       string `json:"name"`
	Kind       string `json:"kind"`
	Version    string `json:"version"`
	Generation uint64 `json:"generation"`
	Redacted   bool   `json:"redacted"`
}

// ComputeDigest hashes the secret payload so identical re-deliveries keep the
// existing generation without triggering connection pool churn.
func ComputeDigest(kind Kind, parts ...[]byte) [32]byte {
	h := sha256.New()
	h.Write([]byte{byte(kind)})
	for _, p := range parts {
		h.Write([]byte{0})
		h.Write(p)
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

// Store holds the active set of SDS secrets. Reads return defensive copies or
// immutable value types so in-flight requests are isolated from rotations.
type Store struct {
	mu      sync.RWMutex
	entries map[string]*Entry
	nextGen atomic.Uint64
}

// NewStore creates an empty SecretStore.
func NewStore() *Store {
	return &Store{
		entries: make(map[string]*Entry),
	}
}

// Sync atomically replaces the store contents with entries (SotW full set).
// Entries with identical content keep their existing generation; new or changed
// entries receive a monotonically increasing generation.
func (s *Store) Sync(version string, entries []Entry) error {
	seen := make(map[string]struct{}, len(entries))
	for i := range entries {
		e := &entries[i]
		if e.Name == "" {
			return fmt.Errorf("secret[%d]: name is required", i)
		}
		if _, dup := seen[e.Name]; dup {
			return fmt.Errorf("secret: duplicate name %q", e.Name)
		}
		seen[e.Name] = struct{}{}
		switch e.Kind {
		case KindGeneric:
			if len(e.Generic) == 0 {
				return fmt.Errorf("secret %q: generic secret is empty", e.Name)
			}
			if e.digest == ([32]byte{}) {
				e.digest = ComputeDigest(e.Kind, e.Generic)
			}
		case KindTLSCertificate:
			if len(e.Cert.Certificate) == 0 || e.Cert.PrivateKey == nil {
				return fmt.Errorf("secret %q: tls_certificate is incomplete", e.Name)
			}
		case KindValidationContext:
			if e.RootCAs == nil {
				return fmt.Errorf("secret %q: validation_context root CAs missing", e.Name)
			}
		default:
			return fmt.Errorf("secret %q: unsupported kind %v", e.Name, e.Kind)
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	next := make(map[string]*Entry, len(entries))
	for i := range entries {
		e := entries[i]
		if e.Kind == KindGeneric {
			e.Generic = append([]byte(nil), e.Generic...)
		}
		e.Version = version
		if old, ok := s.entries[e.Name]; ok && old.Kind == e.Kind && old.digest == e.digest && e.digest != ([32]byte{}) {
			e.Generation = old.Generation
		} else {
			e.Generation = s.nextGen.Add(1)
		}
		cp := e
		next[e.Name] = &cp
	}
	s.entries = next
	return nil
}

// Upsert inserts or updates a single secret entry in O(1). Unchanged content
// keeps its existing generation; new or modified entries bump generation.
func (s *Store) Upsert(version string, e Entry) error {
	if e.Name == "" {
		return fmt.Errorf("secret: name is required")
	}
	switch e.Kind {
	case KindGeneric:
		if len(e.Generic) == 0 {
			return fmt.Errorf("secret %q: generic secret is empty", e.Name)
		}
		if e.digest == ([32]byte{}) {
			e.digest = ComputeDigest(e.Kind, e.Generic)
		}
		e.Generic = append([]byte(nil), e.Generic...)
	case KindTLSCertificate:
		if len(e.Cert.Certificate) == 0 || e.Cert.PrivateKey == nil {
			return fmt.Errorf("secret %q: tls_certificate is incomplete", e.Name)
		}
	case KindValidationContext:
		if e.RootCAs == nil {
			return fmt.Errorf("secret %q: validation_context root CAs missing", e.Name)
		}
	default:
		return fmt.Errorf("secret %q: unsupported kind %v", e.Name, e.Kind)
	}

	e.Version = version
	s.mu.Lock()
	if old, ok := s.entries[e.Name]; ok && old.Kind == e.Kind && old.digest == e.digest && e.digest != ([32]byte{}) {
		e.Generation = old.Generation
	} else {
		e.Generation = s.nextGen.Add(1)
	}
	cp := e
	s.entries[e.Name] = &cp
	s.mu.Unlock()
	return nil
}

// Delete removes a single secret entry by name in O(1).
func (s *Store) Delete(name string) {
	if s == nil || name == "" {
		return
	}
	s.mu.Lock()
	delete(s.entries, name)
	s.mu.Unlock()
}

// SetDigest sets the content digest on an Entry (used by decoders).
func (e *Entry) SetDigest(d [32]byte) {
	e.digest = d
}

// GetGeneric returns a fresh copy of the generic secret bytes and its generation.
func (s *Store) GetGeneric(name string) ([]byte, uint64, bool) {
	if s == nil {
		return nil, 0, false
	}
	s.mu.RLock()
	e, ok := s.entries[name]
	if !ok || e.Kind != KindGeneric {
		s.mu.RUnlock()
		return nil, 0, false
	}
	cp := append([]byte(nil), e.Generic...)
	gen := e.Generation
	s.mu.RUnlock()
	return cp, gen, true
}

// GetTLSCertificate returns a copy of the compiled TLS certificate and its generation.
func (s *Store) GetTLSCertificate(name string) (tls.Certificate, uint64, bool) {
	if s == nil {
		return tls.Certificate{}, 0, false
	}
	s.mu.RLock()
	e, ok := s.entries[name]
	if !ok || e.Kind != KindTLSCertificate {
		s.mu.RUnlock()
		return tls.Certificate{}, 0, false
	}
	cert := e.Cert
	gen := e.Generation
	s.mu.RUnlock()
	return cert, gen, true
}

// GetValidationContext returns the compiled RootCAs pool and its generation.
func (s *Store) GetValidationContext(name string) (*x509.CertPool, uint64, bool) {
	if s == nil {
		return nil, 0, false
	}
	s.mu.RLock()
	e, ok := s.entries[name]
	if !ok || e.Kind != KindValidationContext {
		s.mu.RUnlock()
		return nil, 0, false
	}
	pool := e.RootCAs
	gen := e.Generation
	s.mu.RUnlock()
	return pool, gen, true
}

// Has reports whether a secret of the given name and kind is currently stored.
func (s *Store) Has(name string, kind Kind) bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	e, ok := s.entries[name]
	s.mu.RUnlock()
	return ok && e.Kind == kind
}

// KindOf returns the kind of a stored secret if present.
func (s *Store) KindOf(name string) (Kind, bool) {
	if s == nil {
		return 0, false
	}
	s.mu.RLock()
	e, ok := s.entries[name]
	s.mu.RUnlock()
	if !ok {
		return 0, false
	}
	return e.Kind, true
}

// SnapshotRedacted returns sorted metadata of all stored secrets without payloads.
func (s *Store) SnapshotRedacted() []RedactedEntry {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	out := make([]RedactedEntry, 0, len(s.entries))
	for _, e := range s.entries {
		out = append(out, RedactedEntry{
			Name:       e.Name,
			Kind:       e.Kind.String(),
			Version:    e.Version,
			Generation: e.Generation,
			Redacted:   true,
		})
	}
	s.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}
