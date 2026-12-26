// Package routes implements the pure, zero-dependency L1 routing strategy
// kernel. Strategies accept a slice of projected Seat snapshots and return a
// permutation of indices 0..len(seats)-1, with fail-open panic/permutation
// guards and side-effect-free Peek support.
package routes

import (
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	// LowShare is the usage percentage threshold where a seat moves from "fine" to "low".
	LowShare = 90.0
	// SpentShare is the usage percentage threshold where a seat is considered spent.
	SpentShare = 100.0
)

// Seat is the strategy kernel's uniform projection of a candidate member/account/key.
type Seat struct {
	Key       string      // stable unique identifier for stateful tracking (SWRR/Drain/Rotate)
	Account   bool        // true = subscription account, false = API key
	Known     bool        // whether quota/usage percentage is known
	Learns    bool        // quota unknown yet, but response headers/events self-report usage (probe once)
	Used      float64     // used quota percentage 0..100
	WeekLow   bool        // only long window (week) >=90% while short window (5h) has headroom; do not demote
	Soon      []time.Time // reset timestamps of quota windows (larger window first)
	Unreached int         // leading large windows impossible to exhaust before reset (skip in comparison)
	Lost      time.Time   // earliest quota wipe timestamp (excluding nested 5h rate-limit windows)
	Lapse     time.Time   // earliest bonus/check-in credit expiration timestamp
	Lapsing   float64     // fraction of unused credits expiring soon (0..1)
	Pace      float64     // remaining weekly quota / hours until reset
	Weight    float64     // relative weight (>= 0.1, 0.1 precision)
	Resting   bool        // currently in failure rest cooldown
	Spent     bool        // resting/unavailable due to exhausted quota or balance
	Tokens    float64     // exponentially decayed recent token volume (half-life 1h)
	Free      bool        // model is free on this channel
	FreePlan  bool        // account belongs to free/trial plan
	Credits   bool        // can continue via pay-as-you-go extra credits after quota exhaustion
	Trial     bool        // free trial credits (not treated as spent)
	First     bool        // user explicitly prefers consuming this seat's credits first
	Lead      bool        // provider-level "prefer first" flag
	TTFT      float64     // exponentially decayed time-to-first-token (ms)
	TPS       float64     // exponentially decayed generation throughput (tok/s)
	Upload    float64     // estimated extra upload time (ms) for large requests
	Untimed   bool        // non-speed-measurable request (image/audio/embedding/classifier); skip probing
	Left      float64     // prepaid wallet balance
	LeftIn    string      // wallet dimension (provider + "\x00" + unit) to avoid cross-currency comparison
	Priced    bool        // whether price is known at the current timestamp
	Cost      float64     // composite current price (input/1M + output/1M, including peak & channel rates)
	CacheCost float64     // cache-read price per 1M tokens
	Unit      string      // optional pricing unit ("token", "image", "second", etc.) for cross-unit guard
	Window    int         // model context window size (tokens)
}

// Strategy describes a pluggable routing algorithm along with on-demand feature
// flags so callers only compute expensive seat attributes when needed.
type Strategy struct {
	Name        string
	Label       string
	Description string
	Order       func(pool string, seats []Seat) []int
	Exact       bool // true: strictly preserve strategy output order without secondary protocol-fit reorder
	ByUse       bool // needs Seat.Tokens
	ByFree      bool // needs Seat.Free
	ByPlan      bool // needs Seat.FreePlan / Lapse / Lapsing
	BySpeed     bool // needs Seat.TTFT / TPS / Upload
	ByPrice     bool // needs real-time Seat.Cost / CacheCost / Priced
	ByWindow    bool // needs Seat.Window
}

// Meta is a JSON-serializable summary of a registered strategy.
type Meta struct {
	Name        string `json:"name"`
	Label       string `json:"label"`
	Description string `json:"description"`
	Exact       bool   `json:"exact,omitempty"`
	ByUse       bool   `json:"by_use,omitempty"`
	ByFree      bool   `json:"by_free,omitempty"`
	ByPlan      bool   `json:"by_plan,omitempty"`
	BySpeed     bool   `json:"by_speed,omitempty"`
	ByPrice     bool   `json:"by_price,omitempty"`
	ByWindow    bool   `json:"by_window,omitempty"`
}

var (
	regMu    sync.RWMutex
	registry = make(map[string]Strategy)
	aliases  = make(map[string]string)
)

// Register adds or replaces a strategy in the global registry.
func Register(s Strategy, extraAliases ...string) {
	key := canonicalName(s.Name)
	if key == "" {
		return
	}
	s.Name = key
	regMu.Lock()
	registry[key] = s
	for _, a := range extraAliases {
		if ak := canonicalName(a); ak != "" && ak != key {
			aliases[ak] = key
		}
	}
	regMu.Unlock()
}

// Get looks up a strategy by name or alias. Empty name resolves to "smart".
func Get(name string) (Strategy, bool) {
	key := canonicalName(name)
	if key == "" {
		key = "smart"
	}
	regMu.RLock()
	defer regMu.RUnlock()
	if s, ok := registry[key]; ok {
		return s, true
	}
	if canon, ok := aliases[key]; ok {
		s, ok2 := registry[canon]
		return s, ok2
	}
	return Strategy{}, false
}

// Resolve returns the named strategy or falls back to "smart".
func Resolve(name string) Strategy {
	if s, ok := Get(name); ok {
		return s
	}
	s, _ := Get("smart")
	return s
}

// List returns metadata for all registered strategies sorted by name.
func List() []Meta {
	regMu.RLock()
	defer regMu.RUnlock()
	out := make([]Meta, 0, len(registry))
	for _, s := range registry {
		out = append(out, Meta{
			Name:        s.Name,
			Label:       s.Label,
			Description: s.Description,
			Exact:       s.Exact,
			ByUse:       s.ByUse,
			ByFree:      s.ByFree,
			ByPlan:      s.ByPlan,
			BySpeed:     s.BySpeed,
			ByPrice:     s.ByPrice,
			ByWindow:    s.ByWindow,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// IsPooled reports whether strategyName participates in pooled scheduling
// (as opposed to fixed ordered/weighted/manual routing).
func IsPooled(strategyName string) bool {
	s := Resolve(strategyName)
	switch s.Name {
	case "ordered", "weighted", "manual":
		return false
	default:
		return true
	}
}

// Apply runs strategy s on seats for pool with Fail-Open protection:
// any panic or invalid index permutation falls back to identity order 0..n-1.
func Apply(s Strategy, pool string, seats []Seat) (order []int) {
	n := len(seats)
	if n == 0 {
		return nil
	}
	if n == 1 || s.Order == nil {
		return identityOrder(n)
	}
	defer func() {
		if r := recover(); r != nil {
			order = identityOrder(n)
		}
	}()
	order = s.Order(pool, seats)
	if !validPermutation(order, n) {
		return identityOrder(n)
	}
	return order
}

// ApplyByName resolves strategyName (defaulting to "smart") and calls Apply.
func ApplyByName(strategyName, pool string, seats []Seat) []int {
	return Apply(Resolve(strategyName), pool, seats)
}

func canonicalName(name string) string {
	s := strings.ToLower(strings.TrimSpace(name))
	s = strings.ReplaceAll(s, "-", "_")
	s = strings.ReplaceAll(s, " ", "_")
	return s
}

func identityOrder(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	return out
}

func validPermutation(order []int, n int) bool {
	if len(order) != n {
		return false
	}
	seen := make([]bool, n)
	for _, idx := range order {
		if idx < 0 || idx >= n || seen[idx] {
			return false
		}
		seen[idx] = true
	}
	return true
}
