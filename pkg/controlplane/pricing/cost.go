package pricing

import (
	"math"
	"sort"
	"strings"
	"time"
)

// OneHourFor adjusts CacheWrite1h on base price and all tiers according to model
// and channel semantics:
//   - If noOneHourCache is true (e.g. GitHub Copilot bills 1h cache writes at 5m rate),
//     CacheWrite1h is cleared so CostSplit falls back to CacheWrite.
//   - Otherwise, for Claude models where CacheWrite > 0 and CacheWrite1h == 0,
//     automatically fills CacheWrite1h = 2 * Input (Anthropic 1h TTL rate) on base & all tiers.
func OneHourFor(p Price, modelID string, noOneHourCache bool) Price {
	cp := p.Clone()
	if noOneHourCache {
		cp.CacheWrite1h = 0
		for i := range cp.Tiers {
			cp.Tiers[i].CacheWrite1h = 0
		}
		return cp
	}
	if strings.Contains(strings.ToLower(modelID), "claude") {
		if cp.CacheWrite > 0 && cp.CacheWrite1h == 0 && cp.Input > 0 {
			cp.CacheWrite1h = round6(cp.Input * 2)
		}
		for i := range cp.Tiers {
			if cp.Tiers[i].CacheWrite > 0 && cp.Tiers[i].CacheWrite1h == 0 && cp.Tiers[i].Input > 0 {
				cp.Tiers[i].CacheWrite1h = round6(cp.Tiers[i].Input * 2)
			}
		}
	}
	return cp
}

// EffectivePrice applies Peak (UTC) and RateWindow (local clock) multipliers to
// base Price for a specific occurrence timestamp t.
func EffectivePrice(base Price, windows []RateWindow, t time.Time) (eff Price, peakFactor float64, windowRate float64) {
	eff = base.Clone()
	peakFactor = 1.0
	windowRate = 1.0

	if pf, hit := PeakMultiplier(base.Peak, t); hit && pf != 1.0 {
		peakFactor = pf
		eff = eff.Scale(pf)
	}
	if wr, hit := MatchRateWindow(windows, t); hit && wr != 1.0 {
		windowRate = wr
		eff = eff.Scale(wr)
	}
	return eff, peakFactor, windowRate
}

// CostSplit computes the exact request cost in USD and integer micros (1 USD = 1,000,000 micros)
// using the normalized 5-component usage, context length tier switching (> tier.Above),
// and 5m/1h cache-write split.
func CostSplit(price Price, u NormalizedUsage, windows []RateWindow, occurredAt time.Time) CostResult {
	eff, peakFactor, windowRate := EffectivePrice(price, windows, occurredAt)

	input := maxInt64(u.Input, 0)
	output := maxInt64(u.Output, 0)
	cacheRead := maxInt64(u.CacheRead, 0)
	cacheWrite := maxInt64(u.CacheWrite, 0)
	cacheWrite1h := minInt64(maxInt64(u.CacheWrite1h, 0), cacheWrite)
	cacheWrite5m := cacheWrite - cacheWrite1h

	// Context length tier switching: strict > tier.Above switches the ENTIRE request
	// to the highest matching tier.
	totalPrompt := input + cacheRead + cacheWrite
	flatIn := eff.Input
	flatOut := eff.Output
	flatCR := eff.CacheRead
	flatCW := eff.CacheWrite
	flatCW1h := eff.CacheWrite1h
	var tierApplied int64

	if len(eff.Tiers) > 0 {
		tiers := eff.Tiers
		if !sort.SliceIsSorted(tiers, func(i, j int) bool { return tiers[i].Above < tiers[j].Above }) {
			tiers = append([]Tier(nil), tiers...)
			sort.Slice(tiers, func(i, j int) bool { return tiers[i].Above < tiers[j].Above })
		}
		for _, tier := range tiers {
			if totalPrompt > tier.Above {
				tierApplied = tier.Above
				flatIn = tier.Input
				flatOut = tier.Output
				flatCR = tier.CacheRead
				flatCW = tier.CacheWrite
				flatCW1h = tier.CacheWrite1h
			}
		}
	}

	write1hRate := flatCW1h
	if write1hRate <= 0 {
		write1hRate = flatCW
	}

	costUSD := (float64(input)*flatIn +
		float64(output)*flatOut +
		float64(cacheRead)*flatCR +
		float64(cacheWrite5m)*flatCW +
		float64(cacheWrite1h)*write1hRate) / 1_000_000.0

	if costUSD < 0 || math.IsNaN(costUSD) || math.IsInf(costUSD, 0) {
		costUSD = 0
	}

	return CostResult{
		CostUSD:         costUSD,
		CostMicros:      int64(math.Round(costUSD * 1_000_000.0)),
		TierApplied:     tierApplied,
		PeakApplied:     peakFactor != 1.0,
		RateWindowScale: windowRate,
	}
}
