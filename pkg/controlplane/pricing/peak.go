package pricing

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

const (
	// MaxRateWindows caps per-provider time-of-day multiplier rules.
	MaxRateWindows = 8
	// PeakFactor is the multiplier applied during provider peak windows (e.g. DeepSeek, Ollama Cloud).
	PeakFactor = 2.0
)

// ValidateRateWindows checks all RateWindow constraints from the spec:
// max 8 entries, valid HH:MM ("24:00" allowed for end), start != end,
// days in [0..6], 0 < rate <= 1000 with at most 3 decimal places.
func ValidateRateWindows(windows []RateWindow) error {
	if len(windows) > MaxRateWindows {
		return fmt.Errorf("too many rate_windows (%d > %d)", len(windows), MaxRateWindows)
	}
	for i, w := range windows {
		startMin, err := parseClockMinutes(w.Start, false)
		if err != nil {
			return fmt.Errorf("rate_windows[%d].start: %w", i, err)
		}
		endMin, err := parseClockMinutes(w.End, true)
		if err != nil {
			return fmt.Errorf("rate_windows[%d].end: %w", i, err)
		}
		if startMin == endMin {
			return fmt.Errorf("rate_windows[%d]: start and end must differ", i)
		}
		if math.IsNaN(w.Rate) || math.IsInf(w.Rate, 0) || w.Rate <= 0 || w.Rate > 1000 {
			return fmt.Errorf("rate_windows[%d].rate must be in (0, 1000]", i)
		}
		if math.Abs(w.Rate*1000-math.Round(w.Rate*1000)) > 1e-6 {
			return fmt.Errorf("rate_windows[%d].rate supports at most 3 decimal places", i)
		}
		for _, d := range w.Days {
			if d < 0 || d > 6 {
				return fmt.Errorf("rate_windows[%d].days contains invalid weekday %d (must be 0..6)", i, d)
			}
		}
	}
	return nil
}

// MatchRateWindow returns the rate of the first matching RateWindow for timestamp t
// evaluated in t's local timezone (or 1.0 if none match or t is zero).
// Overnight windows (start > end) attribute the post-midnight segment [00:00, end)
// to the previous day's weekday (the window's start day).
func MatchRateWindow(windows []RateWindow, t time.Time) (float64, bool) {
	if len(windows) == 0 || t.IsZero() {
		return 1.0, false
	}
	local := t.Local()
	mins := local.Hour()*60 + local.Minute()
	today := int(local.Weekday())
	yesterday := (today + 6) % 7

	for _, w := range windows {
		startMin, err1 := parseClockMinutes(w.Start, false)
		endMin, err2 := parseClockMinutes(w.End, true)
		if err1 != nil || err2 != nil || startMin == endMin {
			continue
		}
		if startMin < endMin {
			if mins >= startMin && mins < endMin && dayMatches(w.Days, today) {
				return w.Rate, true
			}
		} else {
			// Overnight window: [start, 24:00) belongs to today; [00:00, end) belongs to yesterday.
			if mins >= startMin && dayMatches(w.Days, today) {
				return w.Rate, true
			}
			if mins < endMin && dayMatches(w.Days, yesterday) {
				return w.Rate, true
			}
		}
	}
	return 1.0, false
}

func dayMatches(days []int, weekday int) bool {
	if len(days) == 0 {
		return true
	}
	for _, d := range days {
		if d == weekday {
			return true
		}
	}
	return false
}

// cnHolidays contains major fixed/known Chinese statutory public holidays (YYYY-MM-DD in Asia/Shanghai)
// when DeepSeek peak pricing does not apply.
var cnHolidays = map[string]struct{}{
	// 2025
	"2025-01-01": {}, "2025-01-28": {}, "2025-01-29": {}, "2025-01-30": {}, "2025-01-31": {},
	"2025-02-01": {}, "2025-02-02": {}, "2025-02-03": {}, "2025-02-04": {},
	"2025-04-04": {}, "2025-04-05": {}, "2025-04-06": {},
	"2025-05-01": {}, "2025-05-02": {}, "2025-05-03": {}, "2025-05-04": {}, "2025-05-05": {},
	"2025-05-31": {}, "2025-06-01": {}, "2025-06-02": {},
	"2025-10-01": {}, "2025-10-02": {}, "2025-10-03": {}, "2025-10-04": {},
	"2025-10-05": {}, "2025-10-06": {}, "2025-10-07": {}, "2025-10-08": {},
	// 2026
	"2026-01-01": {}, "2026-01-02": {}, "2026-01-03": {},
	"2026-02-15": {}, "2026-02-16": {}, "2026-02-17": {}, "2026-02-18": {},
	"2026-02-19": {}, "2026-02-20": {}, "2026-02-21": {}, "2026-02-22": {}, "2026-02-23": {},
	"2026-04-04": {}, "2026-04-05": {}, "2026-04-06": {},
	"2026-05-01": {}, "2026-05-02": {}, "2026-05-03": {}, "2026-05-04": {}, "2026-05-05": {},
	"2026-06-19": {}, "2026-06-20": {}, "2026-06-21": {},
	"2026-09-25": {}, "2026-09-26": {}, "2026-09-27": {},
	"2026-10-01": {}, "2026-10-02": {}, "2026-10-03": {}, "2026-10-04": {},
	"2026-10-05": {}, "2026-10-06": {}, "2026-10-07": {},
}

var cstZone = time.FixedZone("CST", 8*3600)

// PeakMultiplier returns PeakFactor (2.0) when peakRule is active at timestamp t,
// or 1.0 otherwise. A zero timestamp always returns 1.0 (off-peak / base price).
func PeakMultiplier(peakRule string, t time.Time) (float64, bool) {
	if peakRule == "" || t.IsZero() {
		return 1.0, false
	}
	u := t.UTC()
	wd := u.Weekday()
	if wd == time.Saturday || wd == time.Sunday {
		return 1.0, false
	}
	hour := u.Hour()

	switch strings.ToLower(strings.TrimSpace(peakRule)) {
	case "deepseek":
		cstDate := u.In(cstZone).Format("2006-01-02")
		if _, isHoliday := cnHolidays[cstDate]; isHoliday {
			return 1.0, false
		}
		// DeepSeek peak: UTC 01:00-04:00 and 06:00-10:00 (Beijing 09:00-12:00 & 14:00-18:00), Mon-Fri non-CN-holiday.
		if (hour >= 1 && hour < 4) || (hour >= 6 && hour < 10) {
			return PeakFactor, true
		}
	case "ollama-cloud", "ollama_cloud":
		// Ollama Cloud peak: UTC 12:00-18:00, Mon-Fri.
		if hour >= 12 && hour < 18 {
			return PeakFactor, true
		}
	}
	return 1.0, false
}

// DefaultPeakRuleForProvider identifies known providers whose catalog list price
// reflects off-peak rates with documented peak multipliers.
func DefaultPeakRuleForProvider(providerID string) string {
	p := strings.ToLower(strings.TrimSpace(providerID))
	switch p {
	case "deepseek":
		return "deepseek"
	case "ollama-cloud", "ollama_cloud":
		return "ollama-cloud"
	default:
		return ""
	}
}

// ValidateOverrides validates user-configured model prices and provider rate windows.
func ValidateOverrides(ov OverridesConfig) error {
	for k, ep := range ov.ModelPrices {
		if strings.TrimSpace(k) == "" {
			return errors.New("model_prices key must not be empty")
		}
		if _, err := ep.Validate(); err != nil {
			return fmt.Errorf("model_prices[%q]: %w", k, err)
		}
	}
	for pid, pc := range ov.Providers {
		if pc.PriceRate < 0 || pc.PriceRate > 1000 {
			return fmt.Errorf("providers[%q].price_rate must be in [0, 1000]", pid)
		}
		for kid, kr := range pc.KeyPriceRates {
			if kr < 0 || kr > 1000 {
				return fmt.Errorf("providers[%q].key_price_rates[%q] must be in [0, 1000]", pid, kid)
			}
		}
		if err := ValidateRateWindows(pc.RateWindows); err != nil {
			return fmt.Errorf("providers[%q]: %w", pid, err)
		}
	}
	return nil
}
