package aigw

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math"
	"strings"
	"sync"
	"time"

	"go-voy/pkg/stats"
)

// CacheTier identifies which cache layer produced a hit.
type CacheTier string

const (
	CacheTierNone     CacheTier = ""
	CacheTierExact    CacheTier = "exact"
	CacheTierSemantic CacheTier = "semantic"
)

// Embedder converts normalized prompt text into a dense embedding vector for
// semantic similarity lookup.
type Embedder interface {
	Embed(ctx context.Context, text string) ([]float32, error)
}

// VectorEntry is one tenant-isolated semantic cache record.
type VectorEntry struct {
	ID          string
	Namespace   string // strictly scoped to teamID + ":" + model
	Vector      []float32
	Response    []byte
	SavedTokens int64
	ExpiresAt   time.Time
}

// VectorStore stores and queries semantic embeddings per tenant namespace.
type VectorStore interface {
	Search(ctx context.Context, namespace string, query []float32, minSimilarity float64) (*VectorEntry, float64, error)
	Upsert(ctx context.Context, entry VectorEntry) error
}

// InMemoryVectorStore is a thread-safe bounded cosine-similarity store suitable
// for single-node semantic caching or testing.
type InMemoryVectorStore struct {
	mu         sync.RWMutex
	maxPerNS   int
	namespaces map[string][]VectorEntry
	now        func() time.Time
}

// NewInMemoryVectorStore builds an InMemoryVectorStore.
func NewInMemoryVectorStore(maxPerNamespace int) *InMemoryVectorStore {
	if maxPerNamespace <= 0 {
		maxPerNamespace = 512
	}
	return &InMemoryVectorStore{
		maxPerNS:   maxPerNamespace,
		namespaces: make(map[string][]VectorEntry),
		now:        time.Now,
	}
}

func (s *InMemoryVectorStore) Search(_ context.Context, namespace string, query []float32, minSimilarity float64) (*VectorEntry, float64, error) {
	if len(query) == 0 {
		return nil, 0, nil
	}
	now := s.now()
	s.mu.RLock()
	defer s.mu.RUnlock()
	list := s.namespaces[namespace]
	var best *VectorEntry
	bestSim := -1.0
	for i := range list {
		e := &list[i]
		if !e.ExpiresAt.IsZero() && now.After(e.ExpiresAt) {
			continue
		}
		sim := cosineSimilarity(query, e.Vector)
		if sim >= minSimilarity && sim > bestSim {
			bestSim = sim
			cp := *e
			cp.Response = append([]byte(nil), e.Response...)
			best = &cp
		}
	}
	return best, bestSim, nil
}

func (s *InMemoryVectorStore) Upsert(_ context.Context, entry VectorEntry) error {
	if len(entry.Vector) == 0 || entry.Namespace == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	list := s.namespaces[entry.Namespace]
	cp := entry
	cp.Vector = append([]float32(nil), entry.Vector...)
	cp.Response = append([]byte(nil), entry.Response...)
	for i := range list {
		if entry.ID != "" && list[i].ID == entry.ID {
			list[i] = cp
			s.namespaces[entry.Namespace] = list
			return nil
		}
	}
	// Evict oldest if at capacity.
	if len(list) >= s.maxPerNS {
		list = list[1:]
	}
	s.namespaces[entry.Namespace] = append(list, cp)
	return nil
}

func cosineSimilarity(a, b []float32) float64 {
	if len(a) == 0 || len(a) != len(b) {
		return 0
	}
	var dot, normA, normB float64
	for i := range a {
		fa, fb := float64(a[i]), float64(b[i])
		dot += fa * fb
		normA += fa * fa
		normB += fb * fb
	}
	if normA == 0 || normB == 0 {
		return 0
	}
	return dot / (math.Sqrt(normA) * math.Sqrt(normB))
}

// ResponseCacheConfig configures the two-tier Exact + Semantic AI response cache.
type ResponseCacheConfig struct {
	MaxExactEntries     int
	TTL                 time.Duration
	AllowNonZeroTemp    bool
	Embedder            Embedder
	VectorStore         VectorStore
	SimilarityThreshold float64
	Registry            *stats.Registry
}

type exactCacheEntry struct {
	response    []byte
	savedTokens int64
	expiresAt   time.Time
}

// ResponseCache implements tenant-isolated Exact (Tier-1) and Semantic (Tier-2)
// LLM response caching.
type ResponseCache struct {
	cfg     ResponseCacheConfig
	mu      sync.RWMutex
	exact   map[string]exactCacheEntry
	order   []string
	now     func() time.Time
	hitEx   *stats.Counter
	hitSem  *stats.Counter
	missCnt *stats.Counter
	savedTk *stats.Counter
}

// NewResponseCache creates a ResponseCache.
func NewResponseCache(cfg ResponseCacheConfig) *ResponseCache {
	if cfg.MaxExactEntries <= 0 {
		cfg.MaxExactEntries = 2048
	}
	if cfg.TTL <= 0 {
		cfg.TTL = 10 * time.Minute
	}
	if cfg.SimilarityThreshold <= 0 || cfg.SimilarityThreshold > 1 {
		cfg.SimilarityThreshold = 0.95
	}
	if cfg.Embedder != nil && cfg.VectorStore == nil {
		cfg.VectorStore = NewInMemoryVectorStore(512)
	}
	rc := &ResponseCache{
		cfg:   cfg,
		exact: make(map[string]exactCacheEntry),
		now:   time.Now,
	}
	if cfg.Registry != nil {
		sc := cfg.Registry.Scope("aigw.")
		rc.hitEx = sc.Counter("cache_hit_total.exact")
		rc.hitSem = sc.Counter("cache_hit_total.semantic")
		rc.missCnt = sc.Counter("cache_miss_total")
		rc.savedTk = sc.Counter("cache_saved_tokens_total")
	}
	return rc
}

// CacheHit describes a successful cache lookup.
type CacheHit struct {
	Tier        CacheTier
	Response    []byte
	SavedTokens int64
	Similarity  float64
}

// Lookup checks Tier-1 Exact Cache first, then Tier-2 Semantic Cache (if configured).
// Caching is strictly isolated by (teamID, protocol, model) to prevent cross-tenant
// and cross-protocol leakage.
func (c *ResponseCache) Lookup(ctx context.Context, teamID, protocol, model string, reqBody []byte) (*CacheHit, bool) {
	if c == nil || len(reqBody) == 0 {
		return nil, false
	}
	key, promptText, eligible := c.buildKeyAndPrompt(teamID, protocol, model, reqBody)
	if !eligible {
		return nil, false
	}

	now := c.now()
	// Tier-1: Exact Cache
	c.mu.RLock()
	entry, ok := c.exact[key]
	c.mu.RUnlock()
	if ok && (entry.expiresAt.IsZero() || now.Before(entry.expiresAt)) {
		if c.hitEx != nil {
			c.hitEx.Inc()
		}
		if c.savedTk != nil && entry.savedTokens > 0 {
			c.savedTk.Add(uint64(entry.savedTokens))
		}
		return &CacheHit{
			Tier:        CacheTierExact,
			Response:    append([]byte(nil), entry.response...),
			SavedTokens: entry.savedTokens,
			Similarity:  1.0,
		}, true
	}

	// Tier-2: Semantic Cache
	if c.cfg.Embedder != nil && c.cfg.VectorStore != nil && promptText != "" {
		vec, err := c.cfg.Embedder.Embed(ctx, promptText)
		if err == nil && len(vec) > 0 {
			ns := teamID + ":" + protocol + ":" + model
			hit, sim, err := c.cfg.VectorStore.Search(ctx, ns, vec, c.cfg.SimilarityThreshold)
			if err == nil && hit != nil {
				if c.hitSem != nil {
					c.hitSem.Inc()
				}
				if c.savedTk != nil && hit.SavedTokens > 0 {
					c.savedTk.Add(uint64(hit.SavedTokens))
				}
				return &CacheHit{
					Tier:        CacheTierSemantic,
					Response:    hit.Response,
					SavedTokens: hit.SavedTokens,
					Similarity:  sim,
				}, true
			}
		}
	}

	if c.missCnt != nil {
		c.missCnt.Inc()
	}
	return nil, false
}

// Store records a successful non-streaming 2xx LLM response into both exact
// and (when configured) semantic caches.
func (c *ResponseCache) Store(ctx context.Context, teamID, protocol, model string, reqBody, respBody []byte, totalTokens int64) {
	if c == nil || len(reqBody) == 0 || len(respBody) == 0 {
		return
	}
	key, promptText, eligible := c.buildKeyAndPrompt(teamID, protocol, model, reqBody)
	if !eligible {
		return
	}
	exp := c.now().Add(c.cfg.TTL)

	c.mu.Lock()
	if _, exists := c.exact[key]; !exists {
		if len(c.order) >= c.cfg.MaxExactEntries {
			oldest := c.order[0]
			c.order = c.order[1:]
			delete(c.exact, oldest)
		}
		c.order = append(c.order, key)
	}
	c.exact[key] = exactCacheEntry{
		response:    append([]byte(nil), respBody...),
		savedTokens: totalTokens,
		expiresAt:   exp,
	}
	c.mu.Unlock()

	if c.cfg.Embedder != nil && c.cfg.VectorStore != nil && promptText != "" {
		vec, err := c.cfg.Embedder.Embed(ctx, promptText)
		if err == nil && len(vec) > 0 {
			_ = c.cfg.VectorStore.Upsert(ctx, VectorEntry{
				ID:          key,
				Namespace:   teamID + ":" + protocol + ":" + model,
				Vector:      vec,
				Response:    respBody,
				SavedTokens: totalTokens,
				ExpiresAt:   exp,
			})
		}
	}
}

func (c *ResponseCache) buildKeyAndPrompt(teamID, protocol, model string, reqBody []byte) (string, string, bool) {
	var obj map[string]any
	if err := json.Unmarshal(reqBody, &obj); err != nil {
		return "", "", false
	}
	if stream, ok := obj["stream"].(bool); ok && stream {
		return "", "", false
	}
	// Do not cache tool-calling requests (side effects / dynamic tool schemas).
	if _, hasTools := obj["tools"]; hasTools {
		return "", "", false
	}
	temp := 0.0
	if t, ok := obj["temperature"].(float64); ok {
		temp = t
		if t > 0 && !c.cfg.AllowNonZeroTemp {
			return "", "", false
		}
	}

	var sb strings.Builder
	extractText := func(v any) {
		var walk func(any)
		walk = func(x any) {
			switch val := x.(type) {
			case string:
				sb.WriteString(strings.TrimSpace(val))
				sb.WriteByte('\n')
			case []any:
				for _, e := range val {
					walk(e)
				}
			case map[string]any:
				if r, ok := val["role"].(string); ok {
					sb.WriteString(r)
					sb.WriteByte(':')
				}
				if ct, ok := val["content"]; ok {
					walk(ct)
				} else if tx, ok := val["text"]; ok {
					walk(tx)
				} else if pts, ok := val["parts"]; ok {
					walk(pts)
				}
			}
		}
		walk(v)
	}

	for _, k := range []string{"system", "systemInstruction", "instructions", "messages", "input", "contents", "prompt"} {
		if v, ok := obj[k]; ok {
			extractText(v)
		}
	}
	promptText := strings.TrimSpace(sb.String())
	if promptText == "" {
		return "", "", false
	}

	canonical, _ := json.Marshal(struct {
		Team           string  `json:"t"`
		Protocol       string  `json:"proto"`
		Model          string  `json:"m"`
		Temperature    float64 `json:"temp"`
		ResponseFormat any     `json:"rf,omitempty"`
		MaxTokens      any     `json:"mt,omitempty"`
		TopP           any     `json:"tp,omitempty"`
		Seed           any     `json:"seed,omitempty"`
		Prompt         string  `json:"p"`
	}{
		Team:           teamID,
		Protocol:       protocol,
		Model:          model,
		Temperature:    temp,
		ResponseFormat: obj["response_format"],
		MaxTokens:      obj["max_tokens"],
		TopP:           obj["top_p"],
		Seed:           obj["seed"],
		Prompt:         promptText,
	})
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:]), promptText, true
}
