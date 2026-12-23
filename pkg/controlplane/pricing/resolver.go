package pricing

import (
	"context"
	"strings"
	"sync"
	"time"
)

// ResolveRequest identifies a single billing/pricing resolution query.
type ResolveRequest struct {
	Provider   string    `json:"provider"`
	BaseURL    string    `json:"base_url,omitempty"`
	KeyID      string    `json:"key_id,omitempty"`
	Model      string    `json:"model"`
	Served     string    `json:"served,omitempty"`
	OccurredAt time.Time `json:"occurred_at,omitempty"`
}

// Engine combines the three-tier Catalog, upstream dynamic /models pricing,
// user overrides (custom model prices, free markers, price rates, rate windows),
// and query-time batch deduplication (BlockPricer).
type Engine struct {
	catalog *Catalog

	mu            sync.RWMutex
	overrides     OverridesConfig
	customPrices  map[string]Price            // lowercase "provider/model", "provider/*", "*/model"
	freeSet       map[string]struct{}         // lowercase model or "provider/model"
	upstreamPrice map[string]map[string]Price // provider -> lowercase model -> Price
}

// NewEngine creates a pricing Engine backed by catalog (creating a default Catalog if nil).
func NewEngine(catalog *Catalog) *Engine {
	if catalog == nil {
		catalog = NewCatalog(CatalogOptions{})
	}
	return &Engine{
		catalog:       catalog,
		customPrices:  make(map[string]Price),
		freeSet:       make(map[string]struct{}),
		upstreamPrice: make(map[string]map[string]Price),
	}
}

// Catalog returns the underlying three-tier Catalog.
func (e *Engine) Catalog() *Catalog {
	return e.catalog
}

// Sync triggers a catalog sync from models.dev.
func (e *Engine) Sync(ctx context.Context) error {
	return e.catalog.Sync(ctx)
}

// SetOverrides validates and atomically replaces user-configured overrides.
func (e *Engine) SetOverrides(ov OverridesConfig) error {
	if err := ValidateOverrides(ov); err != nil {
		return err
	}
	custom := make(map[string]Price, len(ov.ModelPrices))
	for k, ep := range ov.ModelPrices {
		p, err := ep.Validate()
		if err != nil {
			return err
		}
		custom[strings.ToLower(strings.TrimSpace(k))] = p
	}
	free := make(map[string]struct{}, len(ov.FreeModels))
	for _, fm := range ov.FreeModels {
		if s := strings.ToLower(strings.TrimSpace(fm)); s != "" {
			free[s] = struct{}{}
		}
	}
	e.mu.Lock()
	e.overrides = ov
	e.customPrices = custom
	e.freeSet = free
	e.mu.Unlock()
	return nil
}

// GetOverrides returns a copy of current user overrides.
func (e *Engine) GetOverrides() OverridesConfig {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := OverridesConfig{
		ModelPrices: make(map[string]ExplicitPrice, len(e.overrides.ModelPrices)),
		FreeModels:  append([]string(nil), e.overrides.FreeModels...),
		Providers:   make(map[string]ProviderPricingConfig, len(e.overrides.Providers)),
	}
	for k, v := range e.overrides.ModelPrices {
		out.ModelPrices[k] = v
	}
	for k, v := range e.overrides.Providers {
		cp := v
		if len(v.KeyPriceRates) > 0 {
			cp.KeyPriceRates = make(map[string]float64, len(v.KeyPriceRates))
			for kk, kv := range v.KeyPriceRates {
				cp.KeyPriceRates[kk] = kv
			}
		}
		if len(v.RateWindows) > 0 {
			cp.RateWindows = append([]RateWindow(nil), v.RateWindows...)
		}
		out.Providers[k] = cp
	}
	return out
}

// SetUpstreamModelPrices updates dynamic model prices discovered from an upstream
// aggregator's /models endpoint (e.g., OpenRouter).
func (e *Engine) SetUpstreamModelPrices(providerID string, prices map[string]Price) {
	pid := strings.ToLower(strings.TrimSpace(providerID))
	if pid == "" {
		return
	}
	clean := make(map[string]Price, len(prices))
	for mid, p := range prices {
		lm := strings.ToLower(strings.TrimSpace(mid))
		if lm != "" {
			clean[lm] = p.Clone()
		}
	}
	e.mu.Lock()
	e.upstreamPrice[pid] = clean
	e.mu.Unlock()
}

// ResolveBase resolves the time-independent base tariff and provider rate windows
// following the complete multi-level priority chain from Section 5 of the spec.
func (e *Engine) ResolveBase(req ResolveRequest) (ResolvedTariff, []RateWindow) {
	pid := strings.ToLower(strings.TrimSpace(req.Provider))
	reqModel := strings.TrimSpace(req.Model)
	served := strings.TrimSpace(req.Served)

	e.mu.RLock()
	provCfg := e.providerConfigLocked(pid)
	e.mu.RUnlock()

	baseURL := strings.TrimSpace(req.BaseURL)
	if baseURL == "" {
		baseURL = provCfg.BaseURL
	}

	// Determine model lookup order when upstream served a different model.
	modelsToTry := []string{reqModel}
	if served != "" && !sameModelFamily(reqModel, served) {
		if e.hasUserCustomPrice(pid, reqModel) {
			modelsToTry = []string{reqModel, served}
		} else {
			modelsToTry = []string{served, reqModel}
		}
	} else if served != "" && served != reqModel {
		modelsToTry = []string{reqModel, served}
	}

	var res ResolvedTariff
	for _, candidate := range modelsToTry {
		if candidate == "" {
			continue
		}
		if t, ok := e.resolveSingleModel(pid, baseURL, candidate, provCfg); ok {
			res = t
			break
		}
	}
	if !res.Found {
		return ResolvedTariff{Source: "none"}, provCfg.RateWindows
	}

	// 4. Channel/Key multiplier (PriceRate / KeyPriceRate) applies ONLY to non-user-custom prices.
	channelRate := 1.0
	if !res.UserCustom && res.Source != "free" {
		if kr, ok := provCfg.KeyPriceRates[req.KeyID]; ok && kr > 0 {
			channelRate = kr
		} else if provCfg.PriceRate > 0 {
			channelRate = provCfg.PriceRate
		}
		if channelRate != 1.0 {
			res.Price = res.Price.Scale(channelRate)
		}
	}
	res.ChannelRate = channelRate

	// 5. 1-hour cache write adjustment (Claude auto 2x input; clear if channel bills 1h at 5m).
	activeModel := modelsToTry[0]
	if activeModel == "" && len(modelsToTry) > 1 {
		activeModel = modelsToTry[1]
	}
	res.Price = OneHourFor(res.Price, activeModel, provCfg.NoOneHourCache)

	return res, provCfg.RateWindows
}

// Resolve computes the complete tariff including time-dependent Peak and RateWindow multipliers.
func (e *Engine) Resolve(req ResolveRequest) ResolvedTariff {
	tariff, windows := e.ResolveBase(req)
	if !tariff.Found {
		return tariff
	}
	eff, pf, wr := EffectivePrice(tariff.Price, windows, req.OccurredAt)
	tariff.Price = eff
	tariff.PeakFactor = pf
	tariff.WindowRate = wr
	if !req.OccurredAt.IsZero() {
		tariff.EffectiveTime = req.OccurredAt.UTC().Format(time.RFC3339)
	}
	return tariff
}

// ComputeCost resolves the model tariff and computes the exact cost for usage at req.OccurredAt.
func (e *Engine) ComputeCost(req ResolveRequest, u NormalizedUsage) (ResolvedTariff, CostResult) {
	base, windows := e.ResolveBase(req)
	if !base.Found {
		return base, CostResult{}
	}
	cost := CostSplit(base.Price, u, windows, req.OccurredAt)
	eff, pf, wr := EffectivePrice(base.Price, windows, req.OccurredAt)
	base.Price = eff
	base.PeakFactor = pf
	base.WindowRate = wr
	if !req.OccurredAt.IsZero() {
		base.EffectiveTime = req.OccurredAt.UTC().Format(time.RFC3339)
	}
	return base, cost
}

func (e *Engine) providerConfigLocked(pid string) ProviderPricingConfig {
	if pc, ok := e.overrides.Providers[pid]; ok {
		return pc
	}
	for k, v := range e.overrides.Providers {
		if strings.EqualFold(k, pid) {
			return v
		}
	}
	return ProviderPricingConfig{}
}

func (e *Engine) hasUserCustomPrice(pid, model string) bool {
	if model == "" {
		return false
	}
	lm := strings.ToLower(strings.TrimSpace(model))
	e.mu.RLock()
	defer e.mu.RUnlock()
	if pid != "" {
		if _, ok := e.customPrices[pid+"/"+lm]; ok {
			return true
		}
		if _, ok := e.customPrices[pid+"/*"]; ok {
			return true
		}
	}
	_, ok := e.customPrices["*/"+lm]
	return ok
}

func (e *Engine) resolveSingleModel(pid, baseURL, model string, _ ProviderPricingConfig) (ResolvedTariff, bool) {
	lm := strings.ToLower(strings.TrimSpace(model))
	e.mu.RLock()
	// 1. Free model marker
	if _, ok := e.freeSet[pid+"/"+lm]; ok {
		e.mu.RUnlock()
		return ResolvedTariff{Price: Price{}, Found: true, Source: "free", MatchedKey: pid + "/" + lm}, true
	}
	if _, ok := e.freeSet[lm]; ok {
		e.mu.RUnlock()
		return ResolvedTariff{Price: Price{}, Found: true, Source: "free", MatchedKey: lm}, true
	}

	// 2. User custom price overrides: provider/model -> provider/* -> */model
	if pid != "" {
		if p, ok := e.customPrices[pid+"/"+lm]; ok {
			e.mu.RUnlock()
			return ResolvedTariff{Price: p.Clone(), Found: true, Source: "user_override", MatchedKey: pid + "/" + lm, UserCustom: true}, true
		}
		if p, ok := e.customPrices[pid+"/*"]; ok {
			e.mu.RUnlock()
			return ResolvedTariff{Price: p.Clone(), Found: true, Source: "user_override", MatchedKey: pid + "/*", UserCustom: true}, true
		}
	}
	if p, ok := e.customPrices["*/"+lm]; ok {
		e.mu.RUnlock()
		return ResolvedTariff{Price: p.Clone(), Found: true, Source: "user_override", MatchedKey: "*/" + lm, UserCustom: true}, true
	}

	// 3a. Upstream dynamic /models pricing (e.g., OpenRouter)
	if pm, ok := e.upstreamPrice[pid]; ok {
		if p, ok2 := pm[lm]; ok2 {
			e.mu.RUnlock()
			return ResolvedTariff{Price: p.Clone(), Found: true, Source: "upstream_models", MatchedKey: pid + "/" + lm}, true
		}
		if b := bareID(lm); b != lm {
			if p, ok2 := pm[b]; ok2 {
				e.mu.RUnlock()
				return ResolvedTariff{Price: p.Clone(), Found: true, Source: "upstream_models", MatchedKey: pid + "/" + b}, true
			}
		}
	}
	e.mu.RUnlock()

	// 3b. Direct models.dev Catalog lookup for provider
	if pid != "" {
		if p, mk, ok := e.catalog.PricedBy([]string{pid}, model); ok {
			return ResolvedTariff{Price: p, Found: true, Source: "catalog", MatchedKey: mk}, true
		}
	}

	// 3c. Reverse endpoint lookup by baseURL
	if baseURL != "" {
		if epPID, ok := e.catalog.EndpointCatalog(baseURL); ok && epPID != pid {
			if p, mk, ok2 := e.catalog.PricedBy([]string{epPID}, model); ok2 {
				return ResolvedTariff{Price: p, Found: true, Source: "endpoint_catalog", MatchedKey: mk}, true
			}
		}
	}

	// 3d. Official Maker fallback (MakerPriced)
	var prefer []string
	if pid != "" {
		prefer = []string{pid}
	}
	if p, mk, ok := e.catalog.MakerPriced(prefer, model); ok {
		return ResolvedTariff{Price: p, Found: true, Source: "maker_fallback", MatchedKey: mk}, true
	}

	return ResolvedTariff{}, false
}

// sameModelFamily reports whether served is merely a dated snapshot or prefix
// variant of requested model (e.g. gpt-4o -> gpt-4o-2024-08-06).
func sameModelFamily(requested, served string) bool {
	r := toDashed(stripRegionProfile(bareID(requested)))
	s := toDashed(stripRegionProfile(bareID(served)))
	if r == s {
		return true
	}
	return stripDateSuffix(r) == stripDateSuffix(s)
}

// BlockPricer deduplicates tariff lookups across large batches of usage records
// (e.g., 100k+ records sharing a few dozen (provider, model, served, keyID) tuples).
type BlockPricer struct {
	engine *Engine
	cache  map[blockPriceKey]blockPriceEntry
}

type blockPriceKey struct {
	provider string
	baseURL  string
	keyID    string
	model    string
	served   string
}

type blockPriceEntry struct {
	tariff  ResolvedTariff
	windows []RateWindow
}

// NewBlockPricer creates a per-query batch pricer.
func (e *Engine) NewBlockPricer() *BlockPricer {
	return &BlockPricer{
		engine: e,
		cache:  make(map[blockPriceKey]blockPriceEntry, 64),
	}
}

// Compute computes cost for one record while caching the resolved base tariff per tuple.
func (bp *BlockPricer) Compute(req ResolveRequest, u NormalizedUsage) (ResolvedTariff, CostResult) {
	k := blockPriceKey{
		provider: req.Provider,
		baseURL:  req.BaseURL,
		keyID:    req.KeyID,
		model:    req.Model,
		served:   req.Served,
	}
	entry, ok := bp.cache[k]
	if !ok {
		t, w := bp.engine.ResolveBase(req)
		entry = blockPriceEntry{tariff: t, windows: w}
		bp.cache[k] = entry
	}
	if !entry.tariff.Found {
		return entry.tariff, CostResult{}
	}
	cost := CostSplit(entry.tariff.Price, u, entry.windows, req.OccurredAt)
	return entry.tariff, cost
}
