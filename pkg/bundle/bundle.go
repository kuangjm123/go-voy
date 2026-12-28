// Package bundle provides the unified immutable data-plane configuration
// snapshot (RuntimeBundle) published atomically via atomic.Pointer.
//
// Each incoming request performs a single lock-free BundleStore.Load() at entry
// and reads Routes, AIGW policies, Clusters, and Secrets from that single
// coherent Generation throughout its entire decision phase, eliminating
// cross-filter, cross-stage, and cross-component configuration skew.
package bundle

import (
	"crypto/tls"
	"crypto/x509"
	"sort"
	"sync"
	"sync/atomic"

	"go-voy/pkg/aigw"
	"go-voy/pkg/cowmap"
	"go-voy/pkg/router"
	"go-voy/pkg/secret"
	"go-voy/pkg/upstream"
)

const (
	routeBuckets   = 8
	clusterBuckets = 16
	secretBuckets  = 16
)

// RuntimeBundle is a complete, immutable, versioned data-plane snapshot.
// All sub-tables use sharded COWMaps so incremental Delta publishes share
// unmodified tables and buckets without full-table cloning.
type RuntimeBundle struct {
	Generation uint64
	Routes     *cowmap.Map[*router.Provider]
	AIGW       *aigw.RuntimeSnapshot
	Clusters   *cowmap.Map[*upstream.Cluster]
	Secrets    *cowmap.Map[*secret.Entry]
}

// NewEmpty creates an empty RuntimeBundle at generation 0.
func NewEmpty() *RuntimeBundle {
	return &RuntimeBundle{
		Generation: 0,
		Routes:     cowmap.New[*router.Provider](routeBuckets),
		Clusters:   cowmap.New[*upstream.Cluster](clusterBuckets),
		Secrets:    cowmap.New[*secret.Entry](secretBuckets),
	}
}

// RouteProvider returns the compiled *router.Provider for rcName, or nil.
func (b *RuntimeBundle) RouteProvider(rcName string) *router.Provider {
	if b == nil || b.Routes == nil {
		return nil
	}
	p, _ := b.Routes.Get(rcName)
	return p
}

// Cluster returns the *upstream.Cluster pointer for name, or nil.
func (b *RuntimeBundle) Cluster(name string) *upstream.Cluster {
	if b == nil || b.Clusters == nil {
		return nil
	}
	c, _ := b.Clusters.Get(name)
	return c
}

// GetGeneric returns a defensive copy of a generic secret and its generation.
// Implements aigw.SecretLookup.
func (b *RuntimeBundle) GetGeneric(name string) ([]byte, uint64, bool) {
	if b == nil || b.Secrets == nil {
		return nil, 0, false
	}
	e, ok := b.Secrets.Get(name)
	if !ok || e == nil || e.Kind != secret.KindGeneric {
		return nil, 0, false
	}
	return append([]byte(nil), e.Generic...), e.Generation, true
}

// GetTLSCertificate returns a compiled TLS certificate and its generation.
func (b *RuntimeBundle) GetTLSCertificate(name string) (tls.Certificate, uint64, bool) {
	if b == nil || b.Secrets == nil {
		return tls.Certificate{}, 0, false
	}
	e, ok := b.Secrets.Get(name)
	if !ok || e == nil || e.Kind != secret.KindTLSCertificate {
		return tls.Certificate{}, 0, false
	}
	return e.Cert, e.Generation, true
}

// GetValidationContext returns a compiled RootCAs pool and its generation.
func (b *RuntimeBundle) GetValidationContext(name string) (*x509.CertPool, uint64, bool) {
	if b == nil || b.Secrets == nil {
		return nil, 0, false
	}
	e, ok := b.Secrets.Get(name)
	if !ok || e == nil || e.Kind != secret.KindValidationContext {
		return nil, 0, false
	}
	return e.RootCAs, e.Generation, true
}

// HasSecret reports whether a secret of the given name and kind exists.
func (b *RuntimeBundle) HasSecret(name string, kind secret.Kind) bool {
	if b == nil || b.Secrets == nil {
		return false
	}
	e, ok := b.Secrets.Get(name)
	return ok && e != nil && e.Kind == kind
}

// SnapshotRedactedSecrets returns sorted admin-safe metadata of all secrets.
func (b *RuntimeBundle) SnapshotRedactedSecrets() []secret.RedactedEntry {
	if b == nil || b.Secrets == nil {
		return nil
	}
	out := make([]secret.RedactedEntry, 0, b.Secrets.Len())
	b.Secrets.Range(func(_ string, e *secret.Entry) bool {
		if e != nil {
			out = append(out, secret.RedactedEntry{
				Name:       e.Name,
				Kind:       e.Kind.String(),
				Version:    e.Version,
				Generation: e.Generation,
				Redacted:   true,
			})
		}
		return true
	})
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Store holds the active *RuntimeBundle behind an atomic.Pointer.
type Store struct {
	current atomic.Pointer[RuntimeBundle]

	notifyMu sync.Mutex
	notifyCh chan struct{}
}

// NewStore creates a BundleStore initialized with an empty RuntimeBundle.
func NewStore() *Store {
	s := &Store{
		notifyCh: make(chan struct{}),
	}
	s.current.Store(NewEmpty())
	return s
}

// Load returns the active immutable *RuntimeBundle without locking.
func (s *Store) Load() *RuntimeBundle {
	if s == nil {
		return nil
	}
	return s.current.Load()
}

// Publish atomically installs next as the active RuntimeBundle and wakes any
// Changed() waiters.
func (s *Store) Publish(next *RuntimeBundle) {
	if s == nil || next == nil {
		return
	}
	s.current.Store(next)
	s.notifyMu.Lock()
	if s.notifyCh != nil {
		close(s.notifyCh)
	}
	s.notifyCh = make(chan struct{})
	s.notifyMu.Unlock()
}

// Changed returns a channel that is closed the next time Publish installs a
// new RuntimeBundle. Acquire BEFORE Load() to avoid missing updates.
func (s *Store) Changed() <-chan struct{} {
	if s == nil {
		return nil
	}
	s.notifyMu.Lock()
	if s.notifyCh == nil {
		s.notifyCh = make(chan struct{})
	}
	ch := s.notifyCh
	s.notifyMu.Unlock()
	return ch
}
