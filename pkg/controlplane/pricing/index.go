package pricing

import (
	"encoding/json"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"sync"
)

// rawModelsDevProvider matches one provider entry in https://models.dev/api.json.
type rawModelsDevProvider struct {
	ID     string                       `json:"id"`
	Name   string                       `json:"name"`
	API    string                       `json:"api"`
	Models map[string]rawModelsDevModel `json:"models"`
}

type rawModelsDevModel struct {
	ID               string          `json:"id"`
	Name             string          `json:"name"`
	CanonicalModelID string          `json:"canonical_model_id"`
	Cost             *rawModelsCost  `json:"cost"`
	Modalities       json.RawMessage `json:"modalities"`
}

type rawModelsCost struct {
	Input           float64         `json:"input"`
	Output          float64         `json:"output"`
	CacheRead       float64         `json:"cache_read"`
	CacheWrite      float64         `json:"cache_write"`
	CacheWrite1h    float64         `json:"cache_write_1h"`
	ContextOver200k *rawTierPartial `json:"context_over_200k"`
	Tiers           []rawTierJSON   `json:"tiers"`
}

type rawTierPartial struct {
	Input        *float64 `json:"input"`
	Output       *float64 `json:"output"`
	CacheRead    *float64 `json:"cache_read"`
	CacheWrite   *float64 `json:"cache_write"`
	CacheWrite1h *float64 `json:"cache_write_1h"`
}

type rawTierJSON struct {
	Above        int64    `json:"above"`
	Input        *float64 `json:"input"`
	Output       *float64 `json:"output"`
	CacheRead    *float64 `json:"cache_read"`
	CacheWrite   *float64 `json:"cache_write"`
	CacheWrite1h *float64 `json:"cache_write_1h"`
}

type indexedModel struct {
	ID               string
	Name             string
	CanonicalModelID string
	Price            Price
}

type indexedProvider struct {
	ID          string
	API         string
	Models      map[string]indexedModel
	bare        map[string]string        // bare lowercase -> lexicographically smallest original model ID
	dashed      map[string]string        // bare with '.'->'-' -> smallest original model ID
	canon       map[string]*indexedModel // canonical bare -> ptr (nil means ambiguous conflict, do not guess!)
	canonDashed map[string]*indexedModel
	canonSnap   map[string]*indexedModel
}

type catalogSnapshot struct {
	generation  uint64
	providers   map[string]*indexedProvider
	makerOwners map[string][]string // bare/dashed model -> sorted official maker provider IDs
	endpointMap map[string][]string // normalized api host+path -> provider IDs (excluding -plan)
	modelCount  int
}

const maxMemoEntries = 32768

type memoKey struct {
	generation uint64
	kind       uint8 // 1=PricedBy, 2=MakerPriced
	providers  string
	modelID    string
}

type memoVal struct {
	price      Price
	matchedKey string
	ok         bool
}

type pricedMemo struct {
	mu      sync.RWMutex
	gen     uint64
	entries map[memoKey]memoVal
}

func newPricedMemo() *pricedMemo {
	return &pricedMemo{entries: make(map[memoKey]memoVal, 256)}
}

func (m *pricedMemo) get(k memoKey) (memoVal, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.gen != k.generation {
		return memoVal{}, false
	}
	v, ok := m.entries[k]
	return v, ok
}

func (m *pricedMemo) set(k memoKey, v memoVal) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.gen != k.generation || len(m.entries) >= maxMemoEntries {
		m.entries = make(map[memoKey]memoVal, 256)
		m.gen = k.generation
	}
	m.entries[k] = v
}

func (m *pricedMemo) reset(gen uint64) {
	m.mu.Lock()
	m.gen = gen
	m.entries = make(map[memoKey]memoVal, 256)
	m.mu.Unlock()
}

var (
	dateSuffixRe   = regexp.MustCompile(`-(?:\d{8}|\d{4}-\d{2}-\d{2}|\d{4})$`)
	regionPrefixRe = regexp.MustCompile(`^(?:us|eu|ap|apac|global|ca|jp|au)\.(?:[a-z0-9_-]+\.)?`)
	atContextRe    = regexp.MustCompile(`@\d+[kKmM]$`)
	effortSuffixes = []string{
		"-thinking", "-reasoning", "-high", "-medium", "-low", "-minimal", "-xhigh", "-max", "-none",
	}
)

func bareID(id string) string {
	s := strings.TrimSpace(id)
	if idx := strings.LastIndexByte(s, '/'); idx >= 0 {
		s = s[idx+1:]
	}
	return strings.ToLower(strings.TrimSpace(s))
}

func stripRegionProfile(b string) string {
	return regionPrefixRe.ReplaceAllString(b, "")
}

func toDashed(s string) string {
	return strings.ReplaceAll(s, ".", "-")
}

func stripDateSuffix(s string) string {
	return dateSuffixRe.ReplaceAllString(s, "")
}

func ownAPI(pid, maker string) bool {
	p := strings.ToLower(strings.TrimSpace(pid))
	m := strings.ToLower(strings.TrimSpace(maker))
	if p == "" || m == "" || strings.Contains(p, "-plan") {
		return false
	}
	return p == m || strings.HasPrefix(p, m+"-")
}

func normalizeEndpointKey(rawURL string) string {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return ""
	}
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return ""
	}
	host := strings.ToLower(u.Host)
	path := strings.TrimRight(strings.ToLower(u.Path), "/")
	path = strings.TrimSuffix(path, "/v1")
	return host + path
}

func parsePriceFromRaw(raw *rawModelsCost, peak string) (Price, bool) {
	if raw == nil {
		return Price{}, false
	}
	p := Price{
		Input:        raw.Input,
		Output:       raw.Output,
		CacheRead:    raw.CacheRead,
		CacheWrite:   raw.CacheWrite,
		CacheWrite1h: raw.CacheWrite1h,
		Peak:         peak,
	}
	inheritTier := func(above int64, in, out, cr, cw, cw1h *float64) Tier {
		t := Tier{
			Above:        above,
			Input:        p.Input,
			Output:       p.Output,
			CacheRead:    p.CacheRead,
			CacheWrite:   p.CacheWrite,
			CacheWrite1h: p.CacheWrite1h,
		}
		if in != nil {
			t.Input = *in
		}
		if out != nil {
			t.Output = *out
		}
		if cr != nil {
			t.CacheRead = *cr
		}
		if cw != nil {
			t.CacheWrite = *cw
		}
		if cw1h != nil {
			t.CacheWrite1h = *cw1h
		}
		return t
	}
	if len(raw.Tiers) > 0 {
		for _, rt := range raw.Tiers {
			if rt.Above > 0 {
				p.Tiers = append(p.Tiers, inheritTier(rt.Above, rt.Input, rt.Output, rt.CacheRead, rt.CacheWrite, rt.CacheWrite1h))
			}
		}
	} else if raw.ContextOver200k != nil {
		c := raw.ContextOver200k
		p.Tiers = append(p.Tiers, inheritTier(200_000, c.Input, c.Output, c.CacheRead, c.CacheWrite, c.CacheWrite1h))
	}
	sort.Slice(p.Tiers, func(i, j int) bool { return p.Tiers[i].Above < p.Tiers[j].Above })
	return p, true
}

func samePrice(a, b Price) bool {
	if a.Input != b.Input || a.Output != b.Output || a.CacheRead != b.CacheRead ||
		a.CacheWrite != b.CacheWrite || a.CacheWrite1h != b.CacheWrite1h || len(a.Tiers) != len(b.Tiers) {
		return false
	}
	for i := range a.Tiers {
		if a.Tiers[i] != b.Tiers[i] {
			return false
		}
	}
	return true
}

func putCanon(m map[string]*indexedModel, key string, val indexedModel) {
	if key == "" {
		return
	}
	existing, exists := m[key]
	if !exists {
		cp := val
		m[key] = &cp
		return
	}
	if existing == nil {
		return
	}
	if !samePrice(existing.Price, val.Price) {
		// Price conflict under the same canonical ID -> set nil to refuse guessing.
		m[key] = nil
	}
}

func buildSnapshot(rawJSON []byte, gen uint64) (*catalogSnapshot, error) {
	var parsed map[string]rawModelsDevProvider
	if err := json.Unmarshal(rawJSON, &parsed); err != nil {
		return nil, err
	}

	snap := &catalogSnapshot{
		generation:  gen,
		providers:   make(map[string]*indexedProvider, len(parsed)),
		makerOwners: make(map[string][]string),
		endpointMap: make(map[string][]string),
	}

	makerSet := make(map[string]map[string]struct{})
	addMakerOwner := func(modelKey, pid string) {
		if modelKey == "" || pid == "" {
			return
		}
		if makerSet[modelKey] == nil {
			makerSet[modelKey] = make(map[string]struct{})
		}
		makerSet[modelKey][pid] = struct{}{}
	}

	// Deterministic provider iteration order
	pids := make([]string, 0, len(parsed))
	for pid := range parsed {
		pids = append(pids, pid)
	}
	sort.Strings(pids)

	for _, rawPID := range pids {
		rp := parsed[rawPID]
		pid := strings.ToLower(strings.TrimSpace(rawPID))
		if pid == "" {
			pid = strings.ToLower(strings.TrimSpace(rp.ID))
		}
		if pid == "" {
			continue
		}

		ip := &indexedProvider{
			ID:          pid,
			API:         strings.TrimSpace(rp.API),
			Models:      make(map[string]indexedModel, len(rp.Models)),
			bare:        make(map[string]string, len(rp.Models)),
			dashed:      make(map[string]string, len(rp.Models)),
			canon:       make(map[string]*indexedModel),
			canonDashed: make(map[string]*indexedModel),
			canonSnap:   make(map[string]*indexedModel),
		}

		if epKey := normalizeEndpointKey(ip.API); epKey != "" && !strings.Contains(pid, "-plan") {
			snap.endpointMap[epKey] = append(snap.endpointMap[epKey], pid)
		}

		peakRule := DefaultPeakRuleForProvider(pid)
		mids := make([]string, 0, len(rp.Models))
		for mid := range rp.Models {
			mids = append(mids, mid)
		}
		sort.Strings(mids)

		for _, mid := range mids {
			rm := rp.Models[mid]
			price, hasCost := parsePriceFromRaw(rm.Cost, peakRule)
			if !hasCost {
				continue
			}
			im := indexedModel{
				ID:               mid,
				Name:             rm.Name,
				CanonicalModelID: strings.TrimSpace(rm.CanonicalModelID),
				Price:            price,
			}
			ip.Models[mid] = im
			snap.modelCount++

			b := bareID(mid)
			if prev, ok := ip.bare[b]; !ok || mid < prev {
				ip.bare[b] = mid
			}
			d := toDashed(b)
			if prev, ok := ip.dashed[d]; !ok || mid < prev {
				ip.dashed[d] = mid
			}

			// Canonical model index & maker ownership
			canonMaker := ""
			canonBare := ""
			if im.CanonicalModelID != "" {
				if slash := strings.IndexByte(im.CanonicalModelID, '/'); slash > 0 {
					canonMaker = strings.ToLower(strings.TrimSpace(im.CanonicalModelID[:slash]))
					canonBare = strings.ToLower(strings.TrimSpace(im.CanonicalModelID[slash+1:]))
				} else {
					canonBare = strings.ToLower(strings.TrimSpace(im.CanonicalModelID))
				}
			}

			if !price.IsZero() && canonMaker != "" && ownAPI(pid, canonMaker) {
				cd := toDashed(canonBare)
				cs := stripDateSuffix(cd)
				putCanon(ip.canon, canonBare, im)
				putCanon(ip.canonDashed, cd, im)
				putCanon(ip.canonSnap, cs, im)

				addMakerOwner(canonBare, pid)
				addMakerOwner(cd, pid)
				addMakerOwner(cs, pid)
			}
			if !price.IsZero() && !strings.Contains(pid, "-plan") {
				// Also record direct ownership when provider is a known official maker
				if canonMaker == "" || ownAPI(pid, canonMaker) {
					if isFirstPartyMaker(pid) {
						addMakerOwner(b, pid)
						addMakerOwner(d, pid)
						addMakerOwner(stripDateSuffix(d), pid)
					}
				}
			}
		}

		snap.providers[pid] = ip
	}

	for mKey, pSet := range makerSet {
		owners := make([]string, 0, len(pSet))
		for pid := range pSet {
			owners = append(owners, pid)
		}
		sort.Strings(owners)
		snap.makerOwners[mKey] = owners
	}

	return snap, nil
}

func isFirstPartyMaker(pid string) bool {
	switch pid {
	case "openai", "anthropic", "deepseek", "google", "xai", "mistral", "moonshotai", "alibaba", "zhipuai", "minimax", "cohere", "meta", "ollama-cloud":
		return true
	}
	return false
}

// PricedBy searches the specified provider list in order for modelID using
// exact, bare/region-stripped, variant-stripped, dashed, canonical, and effort-stripped matching.
func (s *catalogSnapshot) pricedBy(providers []string, modelID string, memo *pricedMemo) (Price, string, bool) {
	if s == nil || len(providers) == 0 || strings.TrimSpace(modelID) == "" {
		return Price{}, "", false
	}
	mk := memoKey{
		generation: s.generation,
		kind:       1,
		providers:  strings.Join(providers, ","),
		modelID:    modelID,
	}
	if memo != nil {
		if v, ok := memo.get(mk); ok {
			return v.price.Clone(), v.matchedKey, v.ok
		}
	}

	price, matched, ok := s.pricedByUncached(providers, modelID, 0)
	if memo != nil {
		memo.set(mk, memoVal{price: price.Clone(), matchedKey: matched, ok: ok})
	}
	return price, matched, ok
}

func (s *catalogSnapshot) pricedByUncached(providers []string, modelID string, depth int) (Price, string, bool) {
	if depth > 2 {
		return Price{}, "", false
	}
	id := strings.TrimSpace(modelID)
	for _, rawPID := range providers {
		pid := strings.ToLower(strings.TrimSpace(rawPID))
		ip := s.providers[pid]
		if ip == nil {
			continue
		}

		// 1. Exact match
		if im, ok := ip.Models[id]; ok {
			return im.Price.Clone(), pid + "/" + im.ID, true
		}

		// 2. Bare + region profile strip
		b := stripRegionProfile(bareID(id))

		// 3. Variant & tag suffix strip: b, before '(', before ':'
		candidates := []string{b}
		if idx := strings.IndexByte(b, '('); idx > 0 {
			candidates = append(candidates, strings.TrimSpace(b[:idx]))
		}
		if idx := strings.IndexByte(b, ':'); idx > 0 {
			candidates = append(candidates, strings.TrimSpace(b[:idx]))
		}
		for _, c := range candidates {
			if orig, ok := ip.bare[c]; ok {
				return ip.Models[orig].Price.Clone(), pid + "/" + orig, true
			}
		}

		// 4. Dot-to-dash equivalence
		for _, c := range candidates {
			d := toDashed(c)
			if orig, ok := ip.dashed[d]; ok {
				return ip.Models[orig].Price.Clone(), pid + "/" + orig, true
			}
		}

		// 5. Canonical first-party lookup (canon -> canonDashed -> canonSnap)
		for _, c := range candidates {
			if im, exists := ip.canon[c]; exists {
				if im != nil {
					return im.Price.Clone(), pid + "/" + im.ID, true
				}
				continue
			}
			d := toDashed(c)
			if im, exists := ip.canonDashed[d]; exists {
				if im != nil {
					return im.Price.Clone(), pid + "/" + im.ID, true
				}
				continue
			}
			ds := stripDateSuffix(d)
			if im, exists := ip.canonSnap[ds]; exists {
				if im != nil {
					return im.Price.Clone(), pid + "/" + im.ID, true
				}
			}
		}
	}

	// 6. Strip relay @context (e.g. @128k) or effort suffixes (-thinking, -high, etc.) and recurse
	b := stripRegionProfile(bareID(id))
	if idx := strings.IndexByte(b, ':'); idx > 0 {
		b = b[:idx]
	}
	if trimmed := atContextRe.ReplaceAllString(b, ""); trimmed != b && trimmed != "" {
		if p, m, ok := s.pricedByUncached(providers, trimmed, depth+1); ok {
			return p, m, true
		}
	}
	for _, suf := range effortSuffixes {
		if strings.HasSuffix(b, suf) && len(b) > len(suf) {
			trimmed := strings.TrimSuffix(b, suf)
			if p, m, ok := s.pricedByUncached(providers, trimmed, depth+1); ok {
				return p, m, true
			}
		}
	}
	// Strip date suffix as last resort across dashed index
	d := toDashed(b)
	if ds := stripDateSuffix(d); ds != d && ds != "" {
		if p, m, ok := s.pricedByUncached(providers, ds, depth+1); ok {
			return p, m, true
		}
	}

	return Price{}, "", false
}

// MakerPriced finds official first-party maker pricing when a relay/custom provider
// lacks a direct catalog entry.
func (s *catalogSnapshot) makerPriced(prefer []string, modelID string, memo *pricedMemo) (Price, string, bool) {
	if s == nil || strings.TrimSpace(modelID) == "" {
		return Price{}, "", false
	}
	mk := memoKey{
		generation: s.generation,
		kind:       2,
		providers:  strings.Join(prefer, ","),
		modelID:    modelID,
	}
	if memo != nil {
		if v, ok := memo.get(mk); ok {
			return v.price.Clone(), v.matchedKey, v.ok
		}
	}

	b := stripRegionProfile(bareID(modelID))
	if idx := strings.IndexByte(b, ':'); idx > 0 {
		b = b[:idx]
	}
	if idx := strings.IndexByte(b, '('); idx > 0 {
		b = strings.TrimSpace(b[:idx])
	}
	b = atContextRe.ReplaceAllString(b, "")
	for _, suf := range effortSuffixes {
		b = strings.TrimSuffix(b, suf)
	}
	d := toDashed(b)
	ds := stripDateSuffix(d)

	var owners []string
	for _, key := range []string{b, d, ds} {
		if list := s.makerOwners[key]; len(list) > 0 {
			owners = list
			break
		}
	}
	if len(owners) == 0 {
		if memo != nil {
			memo.set(mk, memoVal{ok: false})
		}
		return Price{}, "", false
	}

	// Prefer caller-preferred providers that belong to the official owners list.
	ownerSet := make(map[string]struct{}, len(owners))
	for _, o := range owners {
		ownerSet[o] = struct{}{}
	}
	ordered := make([]string, 0, len(owners))
	seen := make(map[string]struct{}, len(owners))
	for _, pref := range prefer {
		lp := strings.ToLower(strings.TrimSpace(pref))
		if _, ok := ownerSet[lp]; ok {
			if _, dup := seen[lp]; !dup {
				seen[lp] = struct{}{}
				ordered = append(ordered, lp)
			}
		}
	}
	for _, o := range owners {
		if _, dup := seen[o]; !dup {
			seen[o] = struct{}{}
			ordered = append(ordered, o)
		}
	}

	price, matched, ok := s.pricedByUncached(ordered, modelID, 0)
	if memo != nil {
		memo.set(mk, memoVal{price: price.Clone(), matchedKey: matched, ok: ok})
	}
	return price, matched, ok
}

// EndpointCatalog resolves a unique models.dev provider ID matching baseURL's host/path.
func (s *catalogSnapshot) endpointCatalog(baseURL string) (string, bool) {
	if s == nil {
		return "", false
	}
	key := normalizeEndpointKey(baseURL)
	if key == "" {
		return "", false
	}
	pids := s.endpointMap[key]
	if len(pids) == 1 {
		return pids[0], true
	}
	return "", false
}
