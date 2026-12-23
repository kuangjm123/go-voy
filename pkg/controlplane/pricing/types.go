// Package pricing implements automatic model pricing catalog synchronization
// (models.dev + atomic disk cache + embedded gzip snapshot + upstream /models pricing),
// multi-protocol usage normalization, model name indexing/canonical matching,
// multi-level tariff resolution (overrides, multipliers, rate windows, peak pricing),
// and context-tiered cost calculation.
package pricing

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Price represents a model's per-1M-token pricing in USD.
type Price struct {
	Input        float64 `json:"input"`
	Output       float64 `json:"output"`
	CacheRead    float64 `json:"cache_read"`
	CacheWrite   float64 `json:"cache_write"`
	CacheWrite1h float64 `json:"cache_write_1h,omitempty"`
	Tiers        []Tier  `json:"tiers,omitempty"`
	Peak         string  `json:"peak,omitempty"`
}

// Tier represents long-context tiered pricing activated when total prompt tokens
// strictly exceed Above (input + cache_read + cache_write > Above).
type Tier struct {
	Above        int64   `json:"above"`
	Input        float64 `json:"input"`
	Output       float64 `json:"output"`
	CacheRead    float64 `json:"cache_read"`
	CacheWrite   float64 `json:"cache_write"`
	CacheWrite1h float64 `json:"cache_write_1h,omitempty"`
}

// Clone returns a deep copy of Price including its Tiers slice.
func (p Price) Clone() Price {
	cp := p
	if len(p.Tiers) > 0 {
		cp.Tiers = append([]Tier(nil), p.Tiers...)
	}
	return cp
}

// IsZero reports whether all base and tier rates are zero.
func (p Price) IsZero() bool {
	if p.Input != 0 || p.Output != 0 || p.CacheRead != 0 || p.CacheWrite != 0 || p.CacheWrite1h != 0 {
		return false
	}
	for _, t := range p.Tiers {
		if t.Input != 0 || t.Output != 0 || t.CacheRead != 0 || t.CacheWrite != 0 || t.CacheWrite1h != 0 {
			return false
		}
	}
	return true
}

// Scale returns a copy of Price with all base and tier monetary rates multiplied by factor.
func (p Price) Scale(factor float64) Price {
	if factor == 1 {
		return p.Clone()
	}
	cp := p.Clone()
	cp.Input *= factor
	cp.Output *= factor
	cp.CacheRead *= factor
	cp.CacheWrite *= factor
	cp.CacheWrite1h *= factor
	for i := range cp.Tiers {
		cp.Tiers[i].Input *= factor
		cp.Tiers[i].Output *= factor
		cp.Tiers[i].CacheRead *= factor
		cp.Tiers[i].CacheWrite *= factor
		cp.Tiers[i].CacheWrite1h *= factor
	}
	return cp
}

// ExplicitPrice validates user-configured custom price overrides.
// All 4 base components must be explicitly present (non-nil) and >= 0 to prevent
// accidentally billing $0 when a user omits a field.
type ExplicitPrice struct {
	Input        *float64 `json:"input"`
	Output       *float64 `json:"output"`
	CacheRead    *float64 `json:"cache_read"`
	CacheWrite   *float64 `json:"cache_write"`
	CacheWrite1h *float64 `json:"cache_write_1h,omitempty"`
	Tiers        []Tier   `json:"tiers,omitempty"`
	Peak         string   `json:"peak,omitempty"`
}

// Validate converts ExplicitPrice into a validated Price.
func (e ExplicitPrice) Validate() (Price, error) {
	if e.Input == nil || e.Output == nil || e.CacheRead == nil || e.CacheWrite == nil {
		return Price{}, errors.New("explicit model price must specify input, output, cache_read, and cache_write")
	}
	p := Price{
		Input:      *e.Input,
		Output:     *e.Output,
		CacheRead:  *e.CacheRead,
		CacheWrite: *e.CacheWrite,
		Peak:       strings.TrimSpace(e.Peak),
	}
	if e.CacheWrite1h != nil {
		p.CacheWrite1h = *e.CacheWrite1h
	}
	if p.Input < 0 || p.Output < 0 || p.CacheRead < 0 || p.CacheWrite < 0 || p.CacheWrite1h < 0 {
		return Price{}, errors.New("model price rates must be >= 0")
	}
	for _, t := range e.Tiers {
		if t.Above <= 0 || t.Input < 0 || t.Output < 0 || t.CacheRead < 0 || t.CacheWrite < 0 || t.CacheWrite1h < 0 {
			return Price{}, errors.New("invalid tier pricing values")
		}
		p.Tiers = append(p.Tiers, t)
	}
	return p, nil
}

// RateWindow defines a local-clock time-of-day / day-of-week pricing multiplier.
type RateWindow struct {
	Days  []int   `json:"days,omitempty"` // 0=Sunday .. 6=Saturday; empty=every day
	Start string  `json:"start"`          // "HH:MM"
	End   string  `json:"end"`            // "HH:MM" (allows "24:00")
	Rate  float64 `json:"rate"`           // 0 < rate <= 1000, up to 3 decimals
}

// ProviderPricingConfig holds provider-level billing modifiers.
type ProviderPricingConfig struct {
	BaseURL        string             `json:"base_url,omitempty"`
	PriceRate      float64            `json:"price_rate,omitempty"`      // channel multiplier (e.g., 0.5 or 2.0); <=0 means 1.0
	KeyPriceRates  map[string]float64 `json:"key_price_rates,omitempty"` // per-key override of PriceRate
	RateWindows    []RateWindow       `json:"rate_windows,omitempty"`
	NoOneHourCache bool               `json:"no_one_hour_cache,omitempty"` // e.g., Copilot bills 1h cache write at 5m price
}

// OverridesConfig stores all user-defined custom prices, free-model markers,
// and provider multipliers/windows.
type OverridesConfig struct {
	ModelPrices map[string]ExplicitPrice         `json:"model_prices,omitempty"` // "provider/model", "provider/*", "*/model"
	FreeModels  []string                         `json:"free_models,omitempty"`  // exact or "provider/model"
	Providers   map[string]ProviderPricingConfig `json:"providers,omitempty"`    // keyed by provider ID
}

// NormalizedUsage holds mutually exclusive canonical token counts for billing.
type NormalizedUsage struct {
	Input        int64 `json:"input"`          // non-cached regular input tokens
	Output       int64 `json:"output"`         // total output tokens (including reasoning/thinking)
	CacheRead    int64 `json:"cache_read"`     // cache hit read tokens
	CacheWrite   int64 `json:"cache_write"`    // total cache write tokens (5m + 1h)
	CacheWrite1h int64 `json:"cache_write_1h"` // 1h TTL subset of CacheWrite (<= CacheWrite)
}

// CostResult holds the breakdown of a cost computation.
type CostResult struct {
	CostUSD         float64 `json:"cost_usd"`
	CostMicros      int64   `json:"cost_micros"`
	TierApplied     int64   `json:"tier_applied,omitempty"`
	PeakApplied     bool    `json:"peak_applied,omitempty"`
	RateWindowScale float64 `json:"rate_window_scale,omitempty"`
}

// ResolvedTariff describes how a model's price was resolved.
type ResolvedTariff struct {
	Price         Price   `json:"price"`
	Found         bool    `json:"found"`
	Source        string  `json:"source"` // "free", "user_override", "upstream_models", "catalog", "endpoint_catalog", "maker_fallback", "none"
	MatchedKey    string  `json:"matched_key,omitempty"`
	UserCustom    bool    `json:"user_custom,omitempty"`
	ChannelRate   float64 `json:"channel_rate,omitempty"`
	PeakFactor    float64 `json:"peak_factor,omitempty"`
	WindowRate    float64 `json:"window_rate,omitempty"`
	EffectiveTime string  `json:"effective_time,omitempty"`
}

// CatalogStatus reports the health and provenance of the pricing catalog.
type CatalogStatus struct {
	Source         string    `json:"source"` // "disk_cache", "remote_sync", "bundled_snapshot", "empty"
	CatalogURL     string    `json:"catalog_url"`
	CachePath      string    `json:"cache_path,omitempty"`
	ProviderCount  int       `json:"provider_count"`
	ModelCount     int       `json:"model_count"`
	Generation     uint64    `json:"generation"`
	UpdatedAt      time.Time `json:"updated_at"`
	BundledAt      time.Time `json:"bundled_at"`
	Stale          bool      `json:"stale"`
	LastSyncError  string    `json:"last_sync_error,omitempty"`
	AutoSyncActive bool      `json:"auto_sync_active"`
}

// CatalogModelSummary is a flat search-friendly view of one catalog entry.
type CatalogModelSummary struct {
	Provider         string `json:"provider"`
	ModelID          string `json:"model_id"`
	Name             string `json:"name,omitempty"`
	CanonicalModelID string `json:"canonical_model_id,omitempty"`
	Price            Price  `json:"price"`
}

// OpenRouterPricing represents the per-token string pricing block returned by
// OpenRouter / Kilo / aggregator /v1/models endpoints.
type OpenRouterPricing struct {
	Prompt          string `json:"prompt,omitempty"`
	Completion      string `json:"completion,omitempty"`
	InputCacheRead  string `json:"input_cache_read,omitempty"`
	InputCacheWrite string `json:"input_cache_write,omitempty"`
}

// ParseOpenRouterPricing converts per-token USD strings to USD per 1M tokens.
func ParseOpenRouterPricing(raw OpenRouterPricing) (Price, bool) {
	inVal, okIn := parsePerTokenString(raw.Prompt)
	outVal, okOut := parsePerTokenString(raw.Completion)
	if !okIn && !okOut {
		return Price{}, false
	}
	crVal, _ := parsePerTokenString(raw.InputCacheRead)
	cwVal, _ := parsePerTokenString(raw.InputCacheWrite)
	return Price{
		Input:      round6(inVal * 1_000_000),
		Output:     round6(outVal * 1_000_000),
		CacheRead:  round6(crVal * 1_000_000),
		CacheWrite: round6(cwVal * 1_000_000),
	}, true
}

func parsePerTokenString(s string) (float64, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, false
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return 0, false
	}
	return v, true
}

// FormatPerTokenDecimal converts a USD-per-1M-tokens rate to an exact decimal
// USD-per-token string by shifting the decimal point 6 places left, avoiding
// scientific notation artifacts like "2.9999999999999997e-07".
func FormatPerTokenDecimal(usdPer1M float64) string {
	if usdPer1M <= 0 || math.IsNaN(usdPer1M) || math.IsInf(usdPer1M, 0) {
		return "0"
	}
	// Format cleanly up to 6 fractional digits on per-1M price -> shift left by 6.
	s := strconv.FormatFloat(round6(usdPer1M), 'f', -1, 64)
	dot := strings.IndexByte(s, '.')
	var intPart, fracPart string
	if dot < 0 {
		intPart = s
	} else {
		intPart = s[:dot]
		fracPart = s[dot+1:]
	}
	digits := intPart + fracPart
	shift := len(intPart) - 6
	var out string
	if shift > 0 {
		out = digits[:shift] + "." + digits[shift:]
	} else {
		out = "0." + strings.Repeat("0", -shift) + digits
	}
	out = strings.TrimRight(out, "0")
	out = strings.TrimRight(out, ".")
	if out == "" || out == "0" {
		return "0"
	}
	return out
}

func round6(v float64) float64 {
	return math.Round(v*1_000_000) / 1_000_000
}

var hhmmRe = regexp.MustCompile(`^(\d{2}):(\d{2})$`)

func parseClockMinutes(s string, allow24 bool) (int, error) {
	m := hhmmRe.FindStringSubmatch(strings.TrimSpace(s))
	if m == nil {
		return 0, fmt.Errorf("invalid clock time %q, expected HH:MM", s)
	}
	hh, _ := strconv.Atoi(m[1])
	mm, _ := strconv.Atoi(m[2])
	if allow24 && hh == 24 && mm == 0 {
		return 24 * 60, nil
	}
	if hh < 0 || hh > 23 || mm < 0 || mm > 59 {
		return 0, fmt.Errorf("clock time out of range: %q", s)
	}
	return hh*60 + mm, nil
}
