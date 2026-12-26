// Package routegroup implements the L2 RouteGroup domain model, rule definitions,
// DAG cycle validation, member matching, built-in templates, natural-language
// drafting, Git-style version history diffing, and shared Trace/Dry-Run/Replay schemas.
package routegroup

import (
	"errors"
	"fmt"
	"path"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"

	"go-voy/pkg/routes"
)

const (
	DefaultPatienceSeconds = 60
	MaxPatienceSeconds     = 240
	DefaultIntentSure      = 0.4
	GroupMemberPrefix      = "group/"
)

// AffinityMode controls how session/turn stickiness protects Prompt Cache.
type AffinityMode string

const (
	AffinityAuto    AffinityMode = ""        // default: hold within turn; across turns if cache >= 1024 and not cold
	AffinitySession AffinityMode = "session" // stay on last successful seat across turns
	AffinityTurn    AffinityMode = "turn"    // hold within turn; re-route on new user turn
	AffinityOff     AffinityMode = "off"     // no stickiness
	AffinityStrict  AffinityMode = "strict"  // strictly lock seat even when resting/capped
)

// Group is the authoritative L2 configuration model for an intelligent routing group.
// It maps directly to Magpie's Group schema while adding multi-tenant TeamID scoping.
type Group struct {
	// Identity & compatibility
	ID       string   `json:"id" yaml:"id"`
	TeamID   string   `json:"team_id,omitempty" yaml:"team_id,omitempty"` // "" = platform shared; non-empty = team-scoped
	Name     string   `json:"name,omitempty" yaml:"name,omitempty"`
	ListedAs string   `json:"listed_as,omitempty" yaml:"listed_as,omitempty"`
	Former   []string `json:"former,omitempty" yaml:"former,omitempty"`
	Note     string   `json:"note,omitempty" yaml:"note,omitempty"`
	Family   string   `json:"family,omitempty" yaml:"family,omitempty"`
	Unlists  bool     `json:"unlists,omitempty" yaml:"unlists,omitempty"`
	Disabled bool     `json:"disabled,omitempty" yaml:"disabled,omitempty"`
	Pinned   bool     `json:"pinned,omitempty" yaml:"pinned,omitempty"`

	// Member orchestration
	Members     []string `json:"members,omitempty" yaml:"members,omitempty"`             // "provider/model[:effort]" or "group/<id>"
	Match       []string `json:"match,omitempty" yaml:"match,omitempty"`                 // glob or regex ("re:...") dynamic patterns
	Matched     []string `json:"matched,omitempty" yaml:"-"`                             // derived at runtime/preview
	Placed      []string `json:"placed,omitempty" yaml:"placed,omitempty"`               // explicit placement order for matched members
	Off         []string `json:"off,omitempty" yaml:"off,omitempty"`                     // soft-disabled member refs
	Pick        string   `json:"pick,omitempty" yaml:"pick,omitempty"`                   // manual single-member selection (Routing="manual")
	First       string   `json:"first,omitempty" yaml:"first,omitempty"`                 // temporary pinned seat: "<provider>/<account>" or "member:<ref>"
	StandInsOut []string `json:"stand_ins_out,omitempty" yaml:"stand_ins_out,omitempty"` // members excluded when used as fallback stand-in (unless primary)

	// Scheduling & HA
	Routing      string             `json:"routing,omitempty" yaml:"routing,omitempty"` // strategy name (default "smart")
	Weights      map[string]float64 `json:"weights,omitempty" yaml:"weights,omitempty"`
	WeightTenths map[string]int     `json:"weight_tenths,omitempty" yaml:"weight_tenths,omitempty"`
	Caps         map[string]int     `json:"caps,omitempty" yaml:"caps,omitempty"` // per-member concurrency cap
	Sink         bool               `json:"sink,omitempty" yaml:"sink,omitempty"`
	NoSink       bool               `json:"no_sink,omitempty" yaml:"no_sink,omitempty"`
	Patience     *int               `json:"patience,omitempty" yaml:"patience,omitempty"`       // seconds; nil=60, 0=disabled, max 240
	FirstToken   int                `json:"first_token,omitempty" yaml:"first_token,omitempty"` // streaming TTFT failover timeout (seconds)
	WaitFull     bool               `json:"wait_full,omitempty" yaml:"wait_full,omitempty"`     // true: queue on full primary lane instead of overflowing

	// Affinity & targeted invalidation timestamps
	Affinity  AffinityMode         `json:"affinity,omitempty" yaml:"affinity,omitempty"`
	NoReroute bool                 `json:"no_reroute,omitempty" yaml:"no_reroute,omitempty"`
	RoutedAt  time.Time            `json:"routed_at,omitempty" yaml:"routed_at,omitempty"`
	BehindAt  map[string]time.Time `json:"behind_at,omitempty" yaml:"behind_at,omitempty"`

	// Rules & Intent Classifier
	Rules          []Rule   `json:"rules,omitempty" yaml:"rules,omitempty"`
	Classifier     string   `json:"classifier,omitempty" yaml:"classifier,omitempty"`
	ClassifierMore []string `json:"classifier_more,omitempty" yaml:"classifier_more,omitempty"`
	IntentSure     float64  `json:"intent_sure,omitempty" yaml:"intent_sure,omitempty"` // default 0.4
	ClassifyPrompt string   `json:"classify_prompt,omitempty" yaml:"classify_prompt,omitempty"`
	ClassifyImage  bool     `json:"classify_image,omitempty" yaml:"classify_image,omitempty"`
	Effort         string   `json:"effort,omitempty" yaml:"effort,omitempty"` // "", "auto", "low", "medium", "high", "max"

	// Quality & Security
	Review   string   `json:"review,omitempty" yaml:"review,omitempty"`     // advisor gate member ref
	Accounts []string `json:"accounts,omitempty" yaml:"accounts,omitempty"` // allowed provider/credential_secret allowlist
	Keys     []string `json:"keys,omitempty" yaml:"keys,omitempty"`         // allowed VirtualKey IDs (empty = all keys in scope)
	Redact   *bool    `json:"redact,omitempty" yaml:"redact,omitempty"`     // optional group-level PII redaction override

	// Model capability overrides exposed to agents/clients
	Context      int                  `json:"context,omitempty" yaml:"context,omitempty"`
	Compact      int                  `json:"compact,omitempty" yaml:"compact,omitempty"`
	Output       int                  `json:"output,omitempty" yaml:"output,omitempty"`
	Levels       []string             `json:"levels,omitempty" yaml:"levels,omitempty"`
	Fast         bool                 `json:"fast,omitempty" yaml:"fast,omitempty"`
	Ultra        bool                 `json:"ultra,omitempty" yaml:"ultra,omitempty"`
	Speed        string               `json:"speed,omitempty" yaml:"speed,omitempty"`
	EffortMaps   map[string]string    `json:"effort_maps,omitempty" yaml:"effort_maps,omitempty"`
	GroupEfforts map[string]string    `json:"group_efforts,omitempty" yaml:"group_efforts,omitempty"`

	// Control-plane metadata
	Source    string    `json:"source,omitempty" yaml:"-"`
	SourceRef string    `json:"source_ref,omitempty" yaml:"-"`
	Version   int64     `json:"version,omitempty" yaml:"-"`
	CreatedAt time.Time `json:"created_at,omitempty" yaml:"-"`
	UpdatedAt time.Time `json:"updated_at,omitempty" yaml:"-"`
}

// MemberRef is a parsed static member entry: either nested "group/<id>" or "provider/model[:effort]".
type MemberRef struct {
	Raw      string
	IsGroup  bool
	GroupID  string
	Provider string
	Model    string
	Effort   string
}

var idPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)

// ParseMemberRef parses "group/<id>" or "provider/model[:effort]".
func ParseMemberRef(raw string) MemberRef {
	s := strings.TrimSpace(raw)
	if strings.HasPrefix(strings.ToLower(s), GroupMemberPrefix) {
		return MemberRef{
			Raw:     s,
			IsGroup: true,
			GroupID: strings.TrimSpace(s[len(GroupMemberPrefix):]),
		}
	}
	var prov, rest string
	if idx := strings.IndexByte(s, '/'); idx > 0 {
		prov = strings.TrimSpace(s[:idx])
		rest = strings.TrimSpace(s[idx+1:])
	} else {
		rest = s
	}
	model := rest
	effort := ""
	if colon := strings.LastIndexByte(rest, ':'); colon > 0 {
		candEff := strings.ToLower(strings.TrimSpace(rest[colon+1:]))
		switch candEff {
		case "none", "minimal", "low", "medium", "high", "xhigh", "max", "thinking", "auto":
			model = strings.TrimSpace(rest[:colon])
			effort = candEff
		}
	}
	return MemberRef{
		Raw:      s,
		Provider: prov,
		Model:    model,
		Effort:   effort,
	}
}

// EffectiveRouting returns the normalized routing strategy name (defaulting to "smart").
func (g *Group) EffectiveRouting() string {
	if g == nil || strings.TrimSpace(g.Routing) == "" {
		return "smart"
	}
	return routes.Resolve(g.Routing).Name
}

// Within returns the strategy a child nested group uses when invoked from parent.
// If the child has its own explicit Routing, it uses that; otherwise if parent is
// a pooled strategy (not ordered/weighted/manual), child inherits parent's strategy.
func (g *Group) Within(parentRouting string) string {
	if g == nil {
		return routes.Resolve(parentRouting).Name
	}
	if strings.TrimSpace(g.Routing) != "" {
		return g.EffectiveRouting()
	}
	if parentRouting != "" && routes.IsPooled(parentRouting) {
		return routes.Resolve(parentRouting).Name
	}
	return "smart"
}

// SinkEnabled reports whether 429 rate-limit sinking is active for this group.
func (g *Group) SinkEnabled() bool {
	if g == nil || g.NoSink {
		return false
	}
	r := g.EffectiveRouting()
	if r == "rotate" || r == "weighted" || r == "manual" {
		return false
	}
	// Default enabled unless explicitly turned off via NoSink; also honor explicit Sink=true.
	return g.Sink || !g.NoSink
}

// Waits returns the Patience retry budget duration (default 60s, capped at 240s, 0=disabled).
func (g *Group) Waits() time.Duration {
	if g == nil {
		return DefaultPatienceSeconds * time.Second
	}
	if g.Patience == nil {
		return DefaultPatienceSeconds * time.Second
	}
	v := *g.Patience
	if v <= 0 {
		return 0
	}
	if v > MaxPatienceSeconds {
		v = MaxPatienceSeconds
	}
	return time.Duration(v) * time.Second
}

// ConfidenceThreshold returns IntentSure (default 0.4).
func (g *Group) ConfidenceThreshold() float64 {
	if g == nil || g.IntentSure <= 0 || g.IntentSure > 1 {
		return DefaultIntentSure
	}
	return g.IntentSure
}

// WeightFor returns the decimal weight for a member ref (default 1.0, min 0.1).
func (g *Group) WeightFor(member string) float64 {
	if g == nil {
		return 1.0
	}
	if g.WeightTenths != nil {
		if t, ok := g.WeightTenths[member]; ok && t > 0 {
			return float64(t) / 10.0
		}
	}
	if g.Weights != nil {
		if w, ok := g.Weights[member]; ok && w > 0 {
			if w < 0.1 {
				return 0.1
			}
			return w
		}
	}
	return 1.0
}

// ExposedModelID returns the public model name exposed in /v1/models.
func (g *Group) ExposedModelID() string {
	if g == nil {
		return ""
	}
	if s := strings.TrimSpace(g.ListedAs); s != "" {
		return s
	}
	return GroupMemberPrefix + g.ID
}

// IsOff reports whether member is soft-disabled in this group.
func (g *Group) IsOff(member string) bool {
	if g == nil {
		return false
	}
	return slices.Contains(g.Off, member)
}

// IsStandInOut reports whether member is marked not to be used as a fallback stand-in.
func (g *Group) IsStandInOut(member string) bool {
	if g == nil {
		return false
	}
	return slices.Contains(g.StandInsOut, member)
}

// AllowsKey reports whether virtualKeyID is permitted to use this group.
func (g *Group) AllowsKey(virtualKeyID string) bool {
	if g == nil || len(g.Keys) == 0 {
		return true
	}
	if virtualKeyID == "" {
		return false
	}
	return slices.Contains(g.Keys, virtualKeyID) || slices.Contains(g.Keys, "*")
}

// AllowsAccount reports whether a provider/credential pair is allowed by Accounts whitelist.
func (g *Group) AllowsAccount(provider, credentialSecret string) bool {
	if g == nil || len(g.Accounts) == 0 {
		return true
	}
	combo := provider + "/" + credentialSecret
	for _, a := range g.Accounts {
		if a == "*" || strings.EqualFold(a, provider) || strings.EqualFold(a, credentialSecret) || strings.EqualFold(a, combo) {
			return true
		}
	}
	return false
}

// Clone returns a deep copy of Group.
func (g Group) Clone() Group {
	cp := g
	cp.Former = append([]string(nil), g.Former...)
	cp.Members = append([]string(nil), g.Members...)
	cp.Match = append([]string(nil), g.Match...)
	cp.Matched = append([]string(nil), g.Matched...)
	cp.Placed = append([]string(nil), g.Placed...)
	cp.Off = append([]string(nil), g.Off...)
	cp.StandInsOut = append([]string(nil), g.StandInsOut...)
	cp.ClassifierMore = append([]string(nil), g.ClassifierMore...)
	cp.Accounts = append([]string(nil), g.Accounts...)
	cp.Keys = append([]string(nil), g.Keys...)
	cp.Levels = append([]string(nil), g.Levels...)
	if g.Patience != nil {
		v := *g.Patience
		cp.Patience = &v
	}
	if g.Redact != nil {
		v := *g.Redact
		cp.Redact = &v
	}
	if g.Weights != nil {
		cp.Weights = make(map[string]float64, len(g.Weights))
		for k, v := range g.Weights {
			cp.Weights[k] = v
		}
	}
	if g.WeightTenths != nil {
		cp.WeightTenths = make(map[string]int, len(g.WeightTenths))
		for k, v := range g.WeightTenths {
			cp.WeightTenths[k] = v
		}
	}
	if g.Caps != nil {
		cp.Caps = make(map[string]int, len(g.Caps))
		for k, v := range g.Caps {
			cp.Caps[k] = v
		}
	}
	if g.BehindAt != nil {
		cp.BehindAt = make(map[string]time.Time, len(g.BehindAt))
		for k, v := range g.BehindAt {
			cp.BehindAt[k] = v
		}
	}
	if g.EffortMaps != nil {
		cp.EffortMaps = make(map[string]string, len(g.EffortMaps))
		for k, v := range g.EffortMaps {
			cp.EffortMaps[k] = v
		}
	}
	if g.GroupEfforts != nil {
		cp.GroupEfforts = make(map[string]string, len(g.GroupEfforts))
		for k, v := range g.GroupEfforts {
			cp.GroupEfforts[k] = v
		}
	}
	if len(g.Rules) > 0 {
		cp.Rules = make([]Rule, len(g.Rules))
		for i, r := range g.Rules {
			cp.Rules[i] = r.Clone()
		}
	}
	return cp
}

// ApplyTransitionStamps updates RoutedAt and BehindAt when updating a group from prev to next,
// enabling targeted prompt-cache affinity invalidation only for affected members.
func ApplyTransitionStamps(prev *Group, next *Group, now time.Time) {
	if next == nil {
		return
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if prev == nil {
		next.RoutedAt = now
		return
	}
	if next.RoutedAt.IsZero() {
		next.RoutedAt = prev.RoutedAt
	}
	if next.BehindAt == nil && len(prev.BehindAt) > 0 {
		next.BehindAt = make(map[string]time.Time, len(prev.BehindAt))
		for k, v := range prev.BehindAt {
			next.BehindAt[k] = v
		}
	}
	// If strategy changed, stamp RoutedAt.
	if prev.EffectiveRouting() != next.EffectiveRouting() {
		next.RoutedAt = now
	}
	// If member ordering changed, stamp BehindAt for any member that had a new member inserted ahead of it.
	prevIdx := make(map[string]int, len(prev.Members))
	for i, m := range prev.Members {
		prevIdx[m] = i
	}
	for i, m := range next.Members {
		oldPos, existed := prevIdx[m]
		if !existed {
			continue
		}
		// Check if any member now preceding m was NOT preceding m before.
		for j := 0; j < i; j++ {
			ahead := next.Members[j]
			oldAheadPos, aheadExisted := prevIdx[ahead]
			if !aheadExisted || oldAheadPos > oldPos {
				if next.BehindAt == nil {
					next.BehindAt = make(map[string]time.Time)
				}
				next.BehindAt[m] = now
				break
			}
		}
	}
}

// ValidateGroup validates a single RouteGroup's schema and rules.
func ValidateGroup(g *Group) error {
	if g == nil {
		return errors.New("route group is nil")
	}
	if !idPattern.MatchString(strings.TrimSpace(g.ID)) {
		return fmt.Errorf("invalid route group id %q (expected 1..64 chars of [a-zA-Z0-9._-])", g.ID)
	}
	if strings.TrimSpace(g.Routing) != "" {
		if _, ok := routes.Get(g.Routing); !ok {
			return fmt.Errorf("unknown routing strategy %q", g.Routing)
		}
	}
	switch g.Affinity {
	case AffinityAuto, AffinitySession, AffinityTurn, AffinityOff, AffinityStrict:
	default:
		return fmt.Errorf("invalid affinity mode %q", g.Affinity)
	}
	if g.Patience != nil && (*g.Patience < 0 || *g.Patience > MaxPatienceSeconds) {
		return fmt.Errorf("patience must be in [0, %d] seconds", MaxPatienceSeconds)
	}
	if g.FirstToken < 0 || g.FirstToken > 300 {
		return fmt.Errorf("first_token must be in [0, 300] seconds")
	}
	if g.IntentSure < 0 || g.IntentSure > 1 {
		return fmt.Errorf("intent_sure must be in [0, 1]")
	}
	for m, w := range g.Weights {
		if w <= 0 || w > 1000 {
			return fmt.Errorf("weights[%q] must be in (0, 1000]", m)
		}
	}
	for m, capVal := range g.Caps {
		if capVal < 0 || capVal > 100000 {
			return fmt.Errorf("caps[%q] must be in [0, 100000]", m)
		}
	}
	for i, pat := range g.Match {
		if strings.HasPrefix(pat, "re:") {
			if _, err := regexp.Compile(strings.TrimPrefix(pat, "re:")); err != nil {
				return fmt.Errorf("match[%d] invalid regex: %w", i, err)
			}
		}
	}
	for i, r := range g.Rules {
		if err := ValidateRule(r); err != nil {
			return fmt.Errorf("rules[%d]: %w", i, err)
		}
	}
	return nil
}

// ValidateDAG verifies that nested "group/<id>" references across all groups form a DAG (no cycles).
func ValidateDAG(groups map[string]*Group) error {
	const (
		unvisited = 0
		visiting  = 1
		visited   = 2
	)
	state := make(map[string]int, len(groups))
	var pathStack []string

	var dfs func(id string) error
	dfs = func(id string) error {
		state[id] = visiting
		pathStack = append(pathStack, id)
		g := groups[id]
		if g != nil {
			for _, m := range g.Members {
				ref := ParseMemberRef(m)
				if !ref.IsGroup {
					continue
				}
				child := ref.GroupID
				switch state[child] {
				case visiting:
					return fmt.Errorf("route group cycle detected: %s -> %s", strings.Join(pathStack, " -> "), child)
				case unvisited:
					if _, exists := groups[child]; exists {
						if err := dfs(child); err != nil {
							return err
						}
					}
				}
			}
			for _, r := range g.Rules {
				for _, m := range r.Members {
					ref := ParseMemberRef(m)
					if !ref.IsGroup {
						continue
					}
					child := ref.GroupID
					switch state[child] {
					case visiting:
						return fmt.Errorf("route group cycle detected via rule: %s -> %s", strings.Join(pathStack, " -> "), child)
					case unvisited:
						if _, exists := groups[child]; exists {
							if err := dfs(child); err != nil {
								return err
							}
						}
					}
				}
			}
		}
		pathStack = pathStack[:len(pathStack)-1]
		state[id] = visited
		return nil
	}

	ids := make([]string, 0, len(groups))
	for id := range groups {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		if state[id] == unvisited {
			if err := dfs(id); err != nil {
				return err
			}
		}
	}
	return nil
}

// ResolveDynamicMembers expands Group.Match patterns against availableModels ("provider/model")
// and merges them with static Members respecting Group.Placed ordering and excluding Group.Off.
func ResolveDynamicMembers(g *Group, availableModels []string) (all []string, matched []string) {
	if g == nil {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(g.Members)+len(availableModels))
	for _, m := range g.Members {
		m = strings.TrimSpace(m)
		if m == "" {
			continue
		}
		if _, dup := seen[m]; !dup {
			seen[m] = struct{}{}
			all = append(all, m)
		}
	}
	if len(g.Match) > 0 && len(availableModels) > 0 {
		sortedAvail := append([]string(nil), availableModels...)
		sort.Strings(sortedAvail)
		for _, cand := range sortedAvail {
			if _, dup := seen[cand]; dup {
				continue
			}
			if matchesAnyPattern(cand, g.Match) {
				seen[cand] = struct{}{}
				matched = append(matched, cand)
			}
		}
	}
	// Apply Placed order for matched members if provided.
	if len(matched) > 0 {
		if len(g.Placed) > 0 {
			matchedSet := make(map[string]struct{}, len(matched))
			for _, m := range matched {
				matchedSet[m] = struct{}{}
			}
			var orderedMatched []string
			used := make(map[string]struct{}, len(matched))
			for _, p := range g.Placed {
				if _, ok := matchedSet[p]; ok {
					orderedMatched = append(orderedMatched, p)
					used[p] = struct{}{}
				}
			}
			for _, m := range matched {
				if _, ok := used[m]; !ok {
					orderedMatched = append(orderedMatched, m)
				}
			}
			matched = orderedMatched
		}
		all = append(all, matched...)
	}
	return all, matched
}

func matchesAnyPattern(candidate string, patterns []string) bool {
	lc := strings.ToLower(candidate)
	for _, raw := range patterns {
		pat := strings.TrimSpace(raw)
		if pat == "" {
			continue
		}
		if strings.HasPrefix(pat, "re:") {
			re, err := regexp.Compile(strings.TrimPrefix(pat, "re:"))
			if err == nil && re.MatchString(candidate) {
				return true
			}
			continue
		}
		lp := strings.ToLower(pat)
		if ok, err := path.Match(lp, lc); err == nil && ok {
			return true
		}
		// Also support simple "*" matching across slashes
		if wildcardMatch(lp, lc) {
			return true
		}
	}
	return false
}

func wildcardMatch(pattern, s string) bool {
	if pattern == "*" {
		return true
	}
	parts := strings.Split(pattern, "*")
	if len(parts) == 1 {
		return pattern == s
	}
	if !strings.HasPrefix(s, parts[0]) {
		return false
	}
	rem := s[len(parts[0]):]
	for i := 1; i < len(parts)-1; i++ {
		idx := strings.Index(rem, parts[i])
		if idx < 0 {
			return false
		}
		rem = rem[idx+len(parts[i]):]
	}
	return strings.HasSuffix(rem, parts[len(parts)-1])
}

// LookupGroup resolves a requested model identifier against available RouteGroups
// supporting: "group/<id>", exact "<id>", ListedAs, Former aliases, and "auto/<model>".
// Team-scoped groups matching teamID take precedence over platform-shared groups (TeamID == "").
func LookupGroup(groups map[string]*Group, teamID, requestedModel string) (*Group, string) {
	if len(groups) == 0 || strings.TrimSpace(requestedModel) == "" {
		return nil, ""
	}
	req := strings.TrimSpace(requestedModel)
	reqLower := strings.ToLower(req)

	// Collect visible groups in deterministic precedence: team-scoped first, then platform shared.
	var candidates []*Group
	for _, g := range groups {
		if g == nil || g.Disabled {
			continue
		}
		if g.TeamID != "" && g.TeamID != teamID {
			continue
		}
		candidates = append(candidates, g)
	}
	sort.Slice(candidates, func(i, j int) bool {
		// Team-scoped beats platform-shared; tiebreak by ID.
		iTeam := candidates[i].TeamID != ""
		jTeam := candidates[j].TeamID != ""
		if iTeam != jTeam {
			return iTeam
		}
		return candidates[i].ID < candidates[j].ID
	})

	// 1. Explicit "group/<id>"
	if strings.HasPrefix(reqLower, GroupMemberPrefix) {
		targetID := strings.TrimSpace(req[len(GroupMemberPrefix):])
		for _, g := range candidates {
			if strings.EqualFold(g.ID, targetID) {
				return g, "group_prefix"
			}
		}
	}
	// 2. Exact ListedAs
	for _, g := range candidates {
		if g.ListedAs != "" && strings.EqualFold(g.ListedAs, req) {
			return g, "listed_as"
		}
	}
	// 3. Exact ID
	for _, g := range candidates {
		if strings.EqualFold(g.ID, req) {
			return g, "exact_id"
		}
	}
	// 4. Former alias (backwards compatibility after rename)
	for _, g := range candidates {
		for _, f := range g.Former {
			if strings.EqualFold(f, req) || strings.EqualFold(GroupMemberPrefix+f, req) {
				return g, "former"
			}
		}
	}
	// 5. "auto/<model>" matching Family or ID
	if strings.HasPrefix(reqLower, "auto/") {
		target := strings.TrimSpace(req[len("auto/"):])
		for _, g := range candidates {
			if strings.EqualFold(g.ID, target) || (g.Family != "" && strings.EqualFold(g.Family, target)) {
				return g, "auto_stand_in"
			}
		}
	}
	return nil, ""
}
