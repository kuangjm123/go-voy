package routegroup

import (
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// TimeWindow represents a day-of-week / HH:MM schedule in an optional IANA timezone.
// Overnight windows (Start > End) attribute the [00:00, End) segment to the previous weekday.
type TimeWindow struct {
	Days  []int  `json:"days,omitempty" yaml:"days,omitempty"` // 0=Sunday..6=Saturday; empty=every day
	Start string `json:"start" yaml:"start"`                   // "HH:MM"
	End   string `json:"end" yaml:"end"`                       // "HH:MM" (allows "24:00")
	Zone  string `json:"zone,omitempty" yaml:"zone,omitempty"` // IANA timezone (e.g. "Asia/Shanghai"); empty=local/UTC
}

// Rule defines either a Pause rule (evaluated every request to remove members)
// or a Turn-level routing rule (evaluated at turn start, with controlled mid-turn overrides).
type Rule struct {
	ID            string      `json:"id,omitempty" yaml:"id,omitempty"`
	Name          string      `json:"name,omitempty" yaml:"name,omitempty"`
	Pause         bool        `json:"pause,omitempty" yaml:"pause,omitempty"` // true = hard-remove Members on every request
	Disabled      bool        `json:"disabled,omitempty" yaml:"disabled,omitempty"`
	Members       []string    `json:"members,omitempty" yaml:"members,omitempty"`       // target members (for route) or paused members (for pause)
	Routing       string      `json:"routing,omitempty" yaml:"routing,omitempty"`       // optional strategy override when rule hits
	Effort        string      `json:"effort,omitempty" yaml:"effort,omitempty"`         // optional effort override
	Rank          int         `json:"rank,omitempty" yaml:"rank,omitempty"`             // capability rank (higher = stronger model, for Step-Up/Step-Down/Stay)
	Window        *TimeWindow `json:"window,omitempty" yaml:"window,omitempty"`         // time-of-day window
	Agents        []string    `json:"agents,omitempty" yaml:"agents,omitempty"`         // User-Agent / X-Agent-Name substrings
	Folders       []string    `json:"folders,omitempty" yaml:"folders,omitempty"`       // working directory globs/prefixes
	ExceptFolders []string    `json:"except_folders,omitempty" yaml:"except_folders,omitempty"`
	After         int64       `json:"after,omitempty" yaml:"after,omitempty"`           // cumulative tokens/requests threshold inside window (Pause)
	MinTokens     int64       `json:"min_tokens,omitempty" yaml:"min_tokens,omitempty"` // min prompt tokens
	MaxTokens     int64       `json:"max_tokens,omitempty" yaml:"max_tokens,omitempty"` // max prompt tokens
	HasImage      *bool       `json:"has_image,omitempty" yaml:"has_image,omitempty"`
	HasTools      *bool       `json:"has_tools,omitempty" yaml:"has_tools,omitempty"`
	Compact       *bool       `json:"compact,omitempty" yaml:"compact,omitempty"`       // matches context-compaction requests
	Words         []string    `json:"words,omitempty" yaml:"words,omitempty"`           // keyword/phrase triggers in user text
	Intent        string      `json:"intent,omitempty" yaml:"intent,omitempty"`         // semantic intent label for Classifier
	StepUp        bool        `json:"step_up,omitempty" yaml:"step_up,omitempty"`       // eligible as escalation target when stuck
	StepDown      bool        `json:"step_down,omitempty" yaml:"step_down,omitempty"`   // eligible as cost-saving target after settling
}

// Clone returns a deep copy of Rule.
func (r Rule) Clone() Rule {
	cp := r
	cp.Members = append([]string(nil), r.Members...)
	cp.Agents = append([]string(nil), r.Agents...)
	cp.Folders = append([]string(nil), r.Folders...)
	cp.ExceptFolders = append([]string(nil), r.ExceptFolders...)
	cp.Words = append([]string(nil), r.Words...)
	if r.Window != nil {
		w := *r.Window
		w.Days = append([]int(nil), r.Window.Days...)
		cp.Window = &w
	}
	if r.HasImage != nil {
		v := *r.HasImage
		cp.HasImage = &v
	}
	if r.HasTools != nil {
		v := *r.HasTools
		cp.HasTools = &v
	}
	if r.Compact != nil {
		v := *r.Compact
		cp.Compact = &v
	}
	return cp
}

// MatchInput provides request facts for evaluating Pause and Routing rules.
type MatchInput struct {
	Now          time.Time
	Agent        string
	Folder       string
	PromptTokens int64
	HasImage     bool
	HasTools     bool
	Compact      bool
	UserText     string
	Intent       string
	IntentConf   float64
	WindowUsage  map[string]int64 // optional per-rule cumulative usage within current window
}

var hhmmRe = regexp.MustCompile(`^(\d{2}):(\d{2})$`)

func parseClockMinutes(s string, allow24 bool) (int, error) {
	m := hhmmRe.FindStringSubmatch(strings.TrimSpace(s))
	if m == nil {
		return 0, fmt.Errorf("invalid clock %q, expected HH:MM", s)
	}
	hh, _ := strconv.Atoi(m[1])
	mm, _ := strconv.Atoi(m[2])
	if allow24 && hh == 24 && mm == 0 {
		return 24 * 60, nil
	}
	if hh < 0 || hh > 23 || mm < 0 || mm > 59 {
		return 0, fmt.Errorf("clock %q out of range", s)
	}
	return hh*60 + mm, nil
}

// ValidateTimeWindow validates a TimeWindow definition.
func ValidateTimeWindow(w *TimeWindow) error {
	if w == nil {
		return nil
	}
	sMin, err := parseClockMinutes(w.Start, false)
	if err != nil {
		return fmt.Errorf("window.start: %w", err)
	}
	eMin, err := parseClockMinutes(w.End, true)
	if err != nil {
		return fmt.Errorf("window.end: %w", err)
	}
	if sMin == eMin {
		return fmt.Errorf("window start and end must differ")
	}
	for _, d := range w.Days {
		if d < 0 || d > 6 {
			return fmt.Errorf("window.days invalid weekday %d", d)
		}
	}
	if z := strings.TrimSpace(w.Zone); z != "" {
		if _, err := time.LoadLocation(z); err != nil {
			return fmt.Errorf("window.zone %q: %w", z, err)
		}
	}
	return nil
}

// ValidateRule validates one Rule (both Pause and Turn-routing rules).
func ValidateRule(r Rule) error {
	if err := ValidateTimeWindow(r.Window); err != nil {
		return err
	}
	if r.Pause {
		if r.MinTokens > 0 || r.MaxTokens > 0 || r.HasImage != nil || r.HasTools != nil || r.Compact != nil || len(r.Words) > 0 || strings.TrimSpace(r.Intent) != "" {
			return fmt.Errorf("pause rule only allows window, agents, folders/except_folders, and after conditions")
		}
	}
	if r.MinTokens < 0 || r.MaxTokens < 0 || (r.MaxTokens > 0 && r.MinTokens > r.MaxTokens) {
		return fmt.Errorf("invalid token range [%d, %d]", r.MinTokens, r.MaxTokens)
	}
	if r.After < 0 {
		return fmt.Errorf("after threshold must be >= 0")
	}
	return nil
}

// ActiveAt reports whether TimeWindow w is active at timestamp t.
func (w *TimeWindow) ActiveAt(t time.Time) bool {
	if w == nil {
		return true
	}
	if t.IsZero() {
		t = time.Now()
	}
	loc := time.Local
	if z := strings.TrimSpace(w.Zone); z != "" {
		if loaded, err := time.LoadLocation(z); err == nil {
			loc = loaded
		}
	}
	lt := t.In(loc)
	mins := lt.Hour()*60 + lt.Minute()
	today := int(lt.Weekday())
	yesterday := (today + 6) % 7

	startMin, err1 := parseClockMinutes(w.Start, false)
	endMin, err2 := parseClockMinutes(w.End, true)
	if err1 != nil || err2 != nil || startMin == endMin {
		return false
	}
	dayOK := func(d int) bool {
		return len(w.Days) == 0 || slices.Contains(w.Days, d)
	}
	if startMin < endMin {
		return mins >= startMin && mins < endMin && dayOK(today)
	}
	// Overnight window: [start, 24:00) belongs to today; [00:00, end) belongs to yesterday.
	if mins >= startMin && dayOK(today) {
		return true
	}
	if mins < endMin && dayOK(yesterday) {
		return true
	}
	return false
}

// PausedOut evaluates all Pause rules on g against in on every request and returns
// a map of paused member refs -> triggering rule name/ID.
func PausedOut(g *Group, in MatchInput) map[string]string {
	if g == nil || len(g.Rules) == 0 {
		return nil
	}
	now := in.Now
	if now.IsZero() {
		now = time.Now()
	}
	var paused map[string]string
	for i, r := range g.Rules {
		if !r.Pause || r.Disabled {
			continue
		}
		if !pauseRuleMatches(r, in, now) {
			continue
		}
		label := r.Name
		if label == "" {
			label = r.ID
		}
		if label == "" {
			label = fmt.Sprintf("pause#%d", i+1)
		}
		if paused == nil {
			paused = make(map[string]string)
		}
		if len(r.Members) == 0 {
			paused["*"] = label
		} else {
			for _, m := range r.Members {
				paused[m] = label
			}
		}
	}
	return paused
}

func pauseRuleMatches(r Rule, in MatchInput, now time.Time) bool {
	if r.Window != nil && !r.Window.ActiveAt(now) {
		return false
	}
	if len(r.Agents) > 0 && !matchesAnyAgent(in.Agent, r.Agents) {
		return false
	}
	if len(r.Folders) > 0 && !matchesAnyFolder(in.Folder, r.Folders) {
		return false
	}
	if len(r.ExceptFolders) > 0 && matchesAnyFolder(in.Folder, r.ExceptFolders) {
		return false
	}
	if r.After > 0 {
		key := r.ID
		if key == "" {
			key = r.Name
		}
		if in.WindowUsage == nil || in.WindowUsage[key] < r.After {
			return false
		}
	}
	return true
}

// MatchRule evaluates non-Pause routing rules on g in order and returns the first
// matching rule (and its index). If requireIntent is false, rules with non-empty
// Intent are skipped unless in.Intent already matches.
func MatchRule(g *Group, in MatchInput) (*Rule, int) {
	if g == nil || len(g.Rules) == 0 {
		return nil, -1
	}
	now := in.Now
	if now.IsZero() {
		now = time.Now()
	}
	confMin := g.ConfidenceThreshold()
	for i := range g.Rules {
		r := g.Rules[i]
		if r.Pause || r.Disabled {
			continue
		}
		if !routingRuleMatches(r, in, now, confMin) {
			continue
		}
		cp := r.Clone()
		return &cp, i
	}
	return nil, -1
}

// HasIntentRules reports whether g defines any active non-Pause rule with an Intent label.
func HasIntentRules(g *Group) bool {
	if g == nil {
		return false
	}
	for _, r := range g.Rules {
		if !r.Pause && !r.Disabled && strings.TrimSpace(r.Intent) != "" {
			return true
		}
	}
	return false
}

// IntentLabels returns the deduplicated list of active Intent labels defined on g.
func IntentLabels(g *Group) []string {
	if g == nil {
		return nil
	}
	var out []string
	seen := make(map[string]struct{})
	for _, r := range g.Rules {
		if r.Pause || r.Disabled {
			continue
		}
		lbl := strings.TrimSpace(r.Intent)
		if lbl == "" {
			continue
		}
		if _, dup := seen[lbl]; !dup {
			seen[lbl] = struct{}{}
			out = append(out, lbl)
		}
	}
	return out
}

func routingRuleMatches(r Rule, in MatchInput, now time.Time, confMin float64) bool {
	if r.Window != nil && !r.Window.ActiveAt(now) {
		return false
	}
	if len(r.Agents) > 0 && !matchesAnyAgent(in.Agent, r.Agents) {
		return false
	}
	if len(r.Folders) > 0 && !matchesAnyFolder(in.Folder, r.Folders) {
		return false
	}
	if len(r.ExceptFolders) > 0 && matchesAnyFolder(in.Folder, r.ExceptFolders) {
		return false
	}
	if r.MinTokens > 0 && in.PromptTokens < r.MinTokens {
		return false
	}
	if r.MaxTokens > 0 && in.PromptTokens > r.MaxTokens {
		return false
	}
	if r.HasImage != nil && in.HasImage != *r.HasImage {
		return false
	}
	if r.HasTools != nil && in.HasTools != *r.HasTools {
		return false
	}
	if r.Compact != nil && in.Compact != *r.Compact {
		return false
	}
	if len(r.Words) > 0 && !matchesAnyWord(in.UserText, r.Words) {
		return false
	}
	if intent := strings.TrimSpace(r.Intent); intent != "" {
		if !strings.EqualFold(strings.TrimSpace(in.Intent), intent) {
			return false
		}
		if in.IntentConf > 0 && in.IntentConf < confMin {
			return false
		}
	}
	return true
}

func matchesAnyAgent(agent string, patterns []string) bool {
	la := strings.ToLower(strings.TrimSpace(agent))
	if la == "" {
		return false
	}
	for _, p := range patterns {
		lp := strings.ToLower(strings.TrimSpace(p))
		if lp != "" && (strings.Contains(la, lp) || wildcardMatch(lp, la)) {
			return true
		}
	}
	return false
}

func matchesAnyFolder(folder string, patterns []string) bool {
	clean := filepath.ToSlash(strings.TrimSpace(folder))
	if clean == "" {
		return false
	}
	lc := strings.ToLower(clean)
	for _, p := range patterns {
		lp := strings.ToLower(filepath.ToSlash(strings.TrimSpace(p)))
		if lp == "" {
			continue
		}
		if strings.HasPrefix(lc, lp) || wildcardMatch(lp, lc) || strings.Contains(lc, lp) {
			return true
		}
	}
	return false
}

func matchesAnyWord(text string, words []string) bool {
	lt := strings.ToLower(text)
	if lt == "" {
		return false
	}
	for _, w := range words {
		lw := strings.ToLower(strings.TrimSpace(w))
		if lw != "" && strings.Contains(lt, lw) {
			return true
		}
	}
	return false
}
