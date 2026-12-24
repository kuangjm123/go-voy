package pricing

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultCatalogURL is the official models.dev pricing catalog endpoint.
	DefaultCatalogURL = "https://models.dev/api.json"
	// DefaultStaleTTL triggers background refresh when local cache exceeds 24h.
	DefaultStaleTTL = 24 * time.Hour
	// maxCatalogBodyBytes caps downloaded catalog JSON size (25 MB).
	maxCatalogBodyBytes = 25 << 20
)

// CatalogOptions configures the three-tier pricing catalog loader.
type CatalogOptions struct {
	CatalogURL string
	CacheDir   string
	StaleTTL   time.Duration
	HTTPClient *http.Client
}

// Catalog manages the three-tier models.dev pricing directory:
//  1. Atomic local disk cache (content-deduped, 24h stale check)
//  2. Build-time embedded gzipped snapshot (offline / cold-start fallback)
//  3. Serialized online sync from models.dev/api.json
type Catalog struct {
	catalogURL string
	cachePath  string
	staleTTL   time.Duration
	client     *http.Client

	syncMu sync.Mutex // serializes Sync() calls

	mu            sync.RWMutex
	snap          *catalogSnapshot
	source        string
	updatedAt     time.Time
	lastSyncError string
	autoSyncOn    bool

	gen  atomic.Uint64
	memo *pricedMemo
}

// NewCatalog creates a Catalog and seeds it from disk cache or embedded snapshot.
func NewCatalog(opts CatalogOptions) *Catalog {
	urlStr := strings.TrimSpace(opts.CatalogURL)
	if urlStr == "" {
		urlStr = DefaultCatalogURL
	}
	ttl := opts.StaleTTL
	if ttl <= 0 {
		ttl = DefaultStaleTTL
	}
	cli := opts.HTTPClient
	if cli == nil {
		cli = &http.Client{Timeout: 25 * time.Second}
	}
	var cachePath string
	if dir := strings.TrimSpace(opts.CacheDir); dir != "" {
		cachePath = filepath.Join(dir, "models-dev-api.json")
	}
	c := &Catalog{
		catalogURL: urlStr,
		cachePath:  cachePath,
		staleTTL:   ttl,
		client:     cli,
		source:     "empty",
		memo:       newPricedMemo(),
	}
	c.Seed()
	return c
}

// Seed initializes the catalog using disk cache when newer than BundledAt,
// otherwise extracts the embedded gzip snapshot (writing it atomically to disk
// with mtime=BundledAt when CacheDir is writable, or loading directly into RAM).
func (c *Catalog) Seed() {
	// 1. Check existing disk cache
	if c.cachePath != "" {
		if info, err := os.Stat(c.cachePath); err == nil && !info.ModTime().Before(BundledAt) {
			if raw, rErr := os.ReadFile(c.cachePath); rErr == nil && len(raw) > 0 {
				if err := c.loadBytes(raw, "disk_cache", info.ModTime().UTC()); err == nil {
					return
				}
			}
		}
	}

	// 2. Fallback to embedded gzip snapshot
	raw, err := decodeBundledSnapshot()
	if err != nil || len(raw) == 0 {
		return
	}
	if c.cachePath != "" {
		if wErr := writeFileAtomic(c.cachePath, raw, BundledAt); wErr == nil {
			_ = c.loadBytes(raw, "bundled_snapshot", BundledAt)
			return
		}
	}
	_ = c.loadBytes(raw, "bundled_snapshot", BundledAt)
}

func (c *Catalog) loadBytes(raw []byte, source string, ts time.Time) error {
	nextGen := c.gen.Add(1)
	snap, err := buildSnapshot(raw, nextGen)
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.snap = snap
	c.source = source
	c.updatedAt = ts.UTC()
	if source == "remote_sync" {
		c.lastSyncError = ""
	}
	c.mu.Unlock()
	c.memo.reset(nextGen)
	return nil
}

// Stale reports whether the loaded catalog is older than staleTTL (default 24h).
func (c *Catalog) Stale() bool {
	c.mu.RLock()
	updated := c.updatedAt
	hasSnap := c.snap != nil
	c.mu.RUnlock()
	if !hasSnap || updated.IsZero() {
		return true
	}
	return time.Since(updated) > c.staleTTL
}

// Sync fetches the latest models.dev catalog over HTTP, validates it, deduplicates
// identical payloads by touching mtime without rebuilding indexes, and persists atomically.
func (c *Catalog) Sync(ctx context.Context) error {
	c.syncMu.Lock()
	defer c.syncMu.Unlock()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.catalogURL, nil)
	if err != nil {
		c.recordSyncError(err)
		return err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "aigw-control-plane/pricing-sync")

	resp, err := c.client.Do(req)
	if err != nil {
		c.recordSyncError(err)
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		err = fmt.Errorf("pricing catalog HTTP %d from %s", resp.StatusCode, c.catalogURL)
		c.recordSyncError(err)
		return err
	}

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxCatalogBodyBytes+1))
	if err != nil {
		c.recordSyncError(err)
		return err
	}
	if len(raw) > maxCatalogBodyBytes {
		err = fmt.Errorf("pricing catalog exceeded %d bytes", maxCatalogBodyBytes)
		c.recordSyncError(err)
		return err
	}

	now := time.Now().UTC()

	// Content deduplication: if identical to existing disk cache, touch mtime only.
	if c.cachePath != "" {
		if oldRaw, rErr := os.ReadFile(c.cachePath); rErr == nil && bytes.Equal(oldRaw, raw) {
			_ = os.Chtimes(c.cachePath, now, now)
			c.mu.Lock()
			c.updatedAt = now
			c.lastSyncError = ""
			c.mu.Unlock()
			return nil
		}
	}

	// Validate & rebuild index before touching disk cache
	if err := c.loadBytes(raw, "remote_sync", now); err != nil {
		c.recordSyncError(err)
		return fmt.Errorf("decode pricing catalog: %w", err)
	}

	if c.cachePath != "" {
		_ = writeFileAtomic(c.cachePath, raw, now)
	}
	return nil
}

func (c *Catalog) recordSyncError(err error) {
	c.mu.Lock()
	c.lastSyncError = err.Error()
	c.mu.Unlock()
}

// StartAutoSync runs periodic background catalog refreshes until ctx is canceled.
func (c *Catalog) StartAutoSync(ctx context.Context, interval time.Duration, syncOnStart bool) {
	if interval <= 0 {
		interval = DefaultStaleTTL
	}
	c.mu.Lock()
	c.autoSyncOn = true
	c.mu.Unlock()

	go func() {
		defer func() {
			c.mu.Lock()
			c.autoSyncOn = false
			c.mu.Unlock()
		}()
		if syncOnStart && c.Stale() {
			sCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			_ = c.Sync(sCtx)
			cancel()
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if c.Stale() {
					sCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
					_ = c.Sync(sCtx)
					cancel()
				}
			}
		}
	}()
}

// PricedBy delegates to the active snapshot with generation-keyed memoization.
func (c *Catalog) PricedBy(providers []string, modelID string) (Price, string, bool) {
	c.mu.RLock()
	snap := c.snap
	c.mu.RUnlock()
	if snap == nil {
		return Price{}, "", false
	}
	return snap.pricedBy(providers, modelID, c.memo)
}

// MakerPriced finds official first-party maker pricing with memoization.
func (c *Catalog) MakerPriced(prefer []string, modelID string) (Price, string, bool) {
	c.mu.RLock()
	snap := c.snap
	c.mu.RUnlock()
	if snap == nil {
		return Price{}, "", false
	}
	return snap.makerPriced(prefer, modelID, c.memo)
}

// EndpointCatalog resolves a unique models.dev provider ID matching baseURL.
func (c *Catalog) EndpointCatalog(baseURL string) (string, bool) {
	c.mu.RLock()
	snap := c.snap
	c.mu.RUnlock()
	if snap == nil {
		return "", false
	}
	return snap.endpointCatalog(baseURL)
}

// Status returns current catalog metadata.
func (c *Catalog) Status() CatalogStatus {
	c.mu.RLock()
	defer c.mu.RUnlock()
	st := CatalogStatus{
		Source:         c.source,
		CatalogURL:     c.catalogURL,
		CachePath:      c.cachePath,
		Generation:     c.gen.Load(),
		UpdatedAt:      c.updatedAt,
		BundledAt:      BundledAt,
		LastSyncError:  c.lastSyncError,
		AutoSyncActive: c.autoSyncOn,
	}
	if c.snap != nil {
		st.ProviderCount = len(c.snap.providers)
		st.ModelCount = c.snap.modelCount
	}
	st.Stale = c.snap == nil || c.updatedAt.IsZero() || time.Since(c.updatedAt) > c.staleTTL
	return st
}

// SearchModels returns catalog entries filtered by optional provider and query string.
func (c *Catalog) SearchModels(providerFilter, query string, limit int) []CatalogModelSummary {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	pf := strings.ToLower(strings.TrimSpace(providerFilter))
	q := strings.ToLower(strings.TrimSpace(query))

	c.mu.RLock()
	snap := c.snap
	c.mu.RUnlock()
	if snap == nil {
		return nil
	}

	pids := make([]string, 0, len(snap.providers))
	for pid := range snap.providers {
		if pf != "" && pid != pf {
			continue
		}
		pids = append(pids, pid)
	}
	sort.Strings(pids)

	var out []CatalogModelSummary
	for _, pid := range pids {
		ip := snap.providers[pid]
		mids := make([]string, 0, len(ip.Models))
		for mid := range ip.Models {
			mids = append(mids, mid)
		}
		sort.Strings(mids)
		for _, mid := range mids {
			im := ip.Models[mid]
			if q != "" && !strings.Contains(strings.ToLower(mid), q) &&
				!strings.Contains(strings.ToLower(im.Name), q) &&
				!strings.Contains(strings.ToLower(im.CanonicalModelID), q) &&
				!strings.Contains(pid, q) {
				continue
			}
			out = append(out, CatalogModelSummary{
				Provider:         pid,
				ModelID:          im.ID,
				Name:             im.Name,
				CanonicalModelID: im.CanonicalModelID,
				Price:            im.Price.Clone(),
			})
			if len(out) >= limit {
				return out
			}
		}
	}
	return out
}

func writeFileAtomic(dst string, data []byte, modTime time.Time) error {
	dir := filepath.Dir(dst)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".models-dev-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if !modTime.IsZero() {
		_ = os.Chtimes(tmpName, modTime, modTime)
	}
	if err := os.Rename(tmpName, dst); err != nil {
		// On Windows os.Rename may fail if destination exists; remove and retry once.
		_ = os.Remove(dst)
		if err2 := os.Rename(tmpName, dst); err2 != nil {
			_ = os.Remove(tmpName)
			return err2
		}
	}
	return nil
}
