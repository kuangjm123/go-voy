package aigw

import (
	"encoding/json"
	"errors"
	"math"
	"strings"
	"sync"
	"time"

	"go-voy/pkg/controlplane/pricing"
)

// ErrUnpricedModel is returned when a model is absent from PricingCatalog and
// unpriced_model_policy is REJECT.
var ErrUnpricedModel = errors.New("model is not present in pricing catalog")

const (
	// DefaultBaseCurrency is the Phase 1 locked billing currency.
	DefaultBaseCurrency = "USD"
	// FallbackDefaultInputMicrosPer1M is used when DEFAULT_RATE has 0 configured.
	FallbackDefaultInputMicrosPer1M int64 = 10_000_000 // $10 / 1M tokens = 10 micros/token
	// FallbackDefaultOutputMicrosPer1M is used when DEFAULT_RATE has 0 configured.
	FallbackDefaultOutputMicrosPer1M int64 = 10_000_000
)

var (
	sharedCatalogOnce sync.Once
	sharedCatalog     *pricing.Catalog
	defaultPricing    *RuntimePricing
)

func getSharedCatalog() *pricing.Catalog {
	sharedCatalogOnce.Do(func() {
		sharedCatalog = pricing.NewCatalog(pricing.CatalogOptions{})
	})
	return sharedCatalog
}

// DefaultRuntimePricing returns a RuntimePricing backed by the embedded
// models.dev catalog with DEFAULT_RATE unpriced policy.
func DefaultRuntimePricing() *RuntimePricing {
	getSharedCatalog()
	if defaultPricing == nil {
		defaultPricing, _ = NewRuntimePricing(&PricingCatalog{
			Name:                     "pricing/default",
			PricingVersion:           "bundled-default",
			BaseCurrency:             DefaultBaseCurrency,
			UnpricedModelPolicy:      UnpricedDefaultRate,
			DefaultInputMicrosPer1M:  FallbackDefaultInputMicrosPer1M,
			DefaultOutputMicrosPer1M: FallbackDefaultOutputMicrosPer1M,
		})
	}
	return defaultPricing
}

// PricingCatalogPayload is the JSON payload serialized into PricingCatalog.catalog_json.
type PricingCatalogPayload struct {
	Overrides pricing.OverridesConfig `json:"overrides,omitempty"`
}

// RuntimePricing resolves model prices and computes exact integer micros using
// the bundled models.dev catalog overlaid with xDS-delivered PricingCatalog rules.
type RuntimePricing struct {
	engine                   *pricing.Engine
	version                  string
	baseCurrency             string
	unpricedPolicy           UnpricedModelPolicy
	defaultInputMicrosPer1M  int64
	defaultOutputMicrosPer1M int64
}

// NewRuntimePricing compiles a PricingCatalog xDS resource into an immutable RuntimePricing.
func NewRuntimePricing(cat *PricingCatalog) (*RuntimePricing, error) {
	eng := pricing.NewEngine(getSharedCatalog())
	rp := &RuntimePricing{
		engine:                   eng,
		version:                  "bundled-default",
		baseCurrency:             DefaultBaseCurrency,
		unpricedPolicy:           UnpricedDefaultRate,
		defaultInputMicrosPer1M:  FallbackDefaultInputMicrosPer1M,
		defaultOutputMicrosPer1M: FallbackDefaultOutputMicrosPer1M,
	}
	if cat == nil {
		return rp, nil
	}
	if strings.TrimSpace(cat.PricingVersion) != "" {
		rp.version = strings.TrimSpace(cat.PricingVersion)
	}
	if strings.TrimSpace(cat.BaseCurrency) != "" {
		rp.baseCurrency = strings.ToUpper(strings.TrimSpace(cat.BaseCurrency))
	}
	switch cat.UnpricedModelPolicy {
	case UnpricedDefaultRate, UnpricedTokenOnly, UnpricedReject:
		rp.unpricedPolicy = cat.UnpricedModelPolicy
	default:
		rp.unpricedPolicy = UnpricedDefaultRate
	}
	if cat.DefaultInputMicrosPer1M > 0 {
		rp.defaultInputMicrosPer1M = cat.DefaultInputMicrosPer1M
	}
	if cat.DefaultOutputMicrosPer1M > 0 {
		rp.defaultOutputMicrosPer1M = cat.DefaultOutputMicrosPer1M
	}
	if len(cat.CatalogJSON) > 0 {
		var payload PricingCatalogPayload
		if err := json.Unmarshal(cat.CatalogJSON, &payload); err != nil {
			return nil, err
		}
		if err := eng.SetOverrides(payload.Overrides); err != nil {
			return nil, err
		}
	}
	return rp, nil
}

// Version returns the monotonic pricing_version string for UsageReport attribution.
func (rp *RuntimePricing) Version() string {
	if rp == nil || rp.version == "" {
		return "bundled-default"
	}
	return rp.version
}

// BaseCurrency returns the active catalog base currency (e.g. "USD").
func (rp *RuntimePricing) BaseCurrency() string {
	if rp == nil || rp.baseCurrency == "" {
		return DefaultBaseCurrency
	}
	return rp.baseCurrency
}

// UnpricedPolicy returns the configured unpriced_model_policy.
func (rp *RuntimePricing) UnpricedPolicy() UnpricedModelPolicy {
	if rp == nil || rp.unpricedPolicy == "" {
		return UnpricedDefaultRate
	}
	return rp.unpricedPolicy
}

// EstimateMicros computes pre-request estimated cost in base-currency micros.
// Returns (micros, priced, err). When unpriced_model_policy is REJECT and the
// model is unknown, returns ErrUnpricedModel. When TOKEN_ONLY and unknown,
// returns (0, false, nil).
func (rp *RuntimePricing) EstimateMicros(provider, model string, promptTokens, completionTokens int64, now time.Time) (int64, bool, error) {
	if rp == nil {
		rp = DefaultRuntimePricing()
	}
	if promptTokens < 0 {
		promptTokens = 0
	}
	if completionTokens < 0 {
		completionTokens = 0
	}
	tariff, cost := rp.engine.ComputeCost(pricing.ResolveRequest{
		Provider:   provider,
		Model:      model,
		OccurredAt: now,
	}, pricing.NormalizedUsage{
		Input:  promptTokens,
		Output: completionTokens,
	})
	if tariff.Found {
		return cost.CostMicros, true, nil
	}
	switch rp.unpricedPolicy {
	case UnpricedReject:
		return 0, false, ErrUnpricedModel
	case UnpricedTokenOnly:
		return 0, false, nil
	default:
		return computeDefaultRateMicros(promptTokens, completionTokens, rp.defaultInputMicrosPer1M, rp.defaultOutputMicrosPer1M), false, nil
	}
}

// SettleMicros computes post-response exact cost in base-currency micros using
// ServedModel and fine-grained token components (prompt, cached input, cache
// creation 5m/1h, completion, reasoning).
func (rp *RuntimePricing) SettleMicros(provider, requestedModel, servedModel string, u Usage, now time.Time) (int64, bool) {
	if rp == nil {
		rp = DefaultRuntimePricing()
	}
	nonCachedIn := u.PromptTokens - u.CachedInputTokens - u.CacheCreationTokens
	if nonCachedIn < 0 {
		nonCachedIn = 0
	}
	outTokens := u.CompletionTokens
	if outTokens == 0 && nonCachedIn == 0 && u.CachedInputTokens == 0 && u.CacheCreationTokens == 0 && u.TotalTokens > 0 {
		outTokens = u.TotalTokens
	}
	norm := pricing.NormalizedUsage{
		Input:        nonCachedIn,
		Output:       outTokens,
		CacheRead:    u.CachedInputTokens,
		CacheWrite:   u.CacheCreationTokens,
		CacheWrite1h: u.CacheWrite1hTokens,
	}
	if servedModel == "" {
		servedModel = u.ServedModel
	}
	tariff, cost := rp.engine.ComputeCost(pricing.ResolveRequest{
		Provider:   provider,
		Model:      requestedModel,
		Served:     servedModel,
		OccurredAt: now,
	}, norm)
	if tariff.Found {
		return cost.CostMicros, true
	}
	if rp.unpricedPolicy == UnpricedTokenOnly {
		return 0, false
	}
	return computeDefaultRateMicros(u.PromptTokens, outTokens, rp.defaultInputMicrosPer1M, rp.defaultOutputMicrosPer1M), false
}

func computeDefaultRateMicros(promptTokens, completionTokens, inPer1M, outPer1M int64) int64 {
	if promptTokens <= 0 && completionTokens <= 0 {
		return 0
	}
	// Compute (promptTokens * inPer1M + completionTokens * outPer1M) / 1_000_000
	// safely without int64 overflow using float64 rounded to int64.
	total := (float64(promptTokens)*float64(inPer1M) + float64(completionTokens)*float64(outPer1M)) / 1_000_000.0
	if total <= 0 || math.IsNaN(total) || math.IsInf(total, 0) {
		return 0
	}
	if total >= float64(math.MaxInt64) {
		return math.MaxInt64
	}
	res := int64(math.Round(total))
	if res == 0 && (promptTokens > 0 || completionTokens > 0) && (inPer1M > 0 || outPer1M > 0) {
		return 1
	}
	return res
}
