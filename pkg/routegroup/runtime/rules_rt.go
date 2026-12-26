package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"go-voy/pkg/routegroup"
)

const (
	turnRuleTTL     = 6 * time.Hour
	maxTurnRules    = 4096
)

// ErrClassifierInvalidAnswer signals the classifier returned an unparseable/invalid
// format (must NOT fail over to spend money on the next classifier).
var ErrClassifierInvalidAnswer = errors.New("classifier returned invalid answer format")

// ClassifierInput carries the trimmed context sent to an intent classifier.
type ClassifierInput struct {
	ClassifierRef string
	Labels        []string
	Prompt        string
	SystemPrompt  string
	HasImage      bool
	ClassifyImage bool
	ImageDataURI  string // scaled <= 384px on longest edge when ClassifyImage=true
}

// ClassifierOutput is the normalized classification result.
type ClassifierOutput struct {
	Label      string
	Confidence float64
}

// ClassifierFunc invokes one classifier backend (decision API or lightweight chat model).
// Returning ErrClassifierInvalidAnswer stops fallback immediately; transport/429/5xx errors
// fail over to the next entry in Group.ClassifierMore.
type ClassifierFunc func(ctx context.Context, in ClassifierInput) (ClassifierOutput, error)

// TurnSignal captures runtime tool-loop progress signals for mid-turn Step-Up / Step-Down.
type TurnSignal struct {
	SameTurn      bool   // true for tool-loop follow-up requests in the same user turn
	ToolFailures  int    // consecutive tool errors in current turn
	RepeatedError bool   // identical tool failure repeated
	CriticalError bool   // unrecoverable error (OOM, fatal panic)
	Stalled       bool   // multiple failed steps without editing files
	Settled       bool   // strong model edited files cleanly without errors
	ActiveWindow  int    // context window of currently locked turn model
	ActiveCost    float64
	WeakCost      float64
	CachedTokens  int64
}

type turnRuleRecord struct {
	Rule         *routegroup.Rule `json:"rule,omitempty"`
	RuleIndex    int              `json:"rule_index"`
	WindowBased  bool             `json:"window_based,omitempty"`
	SteppedDown  bool             `json:"stepped_down,omitempty"`
	SteppedUp    bool             `json:"stepped_up,omitempty"`
	Intent       string           `json:"intent,omitempty"`
	IntentConf   float64          `json:"intent_conf,omitempty"`
	Classifier   string           `json:"classifier,omitempty"`
	UpdatedAt    time.Time        `json:"updated_at"`
}

// TurnRuleManager manages turn-locked routing rules, controlled mid-turn overrides
// (Grown / Step-Up / Step-Down), cross-turn cache vs rule tradeoff (Stay / Left / Ended),
// and multi-classifier fallback chains.
type TurnRuleManager struct {
	mu         sync.RWMutex
	turns      map[string]turnRuleRecord // key: groupID + "|" + sessionKey
	kv         SharedKV
	classifier ClassifierFunc
	now        func() time.Time
}

// NewTurnRuleManager constructs a TurnRuleManager.
func NewTurnRuleManager(kv SharedKV, classifier ClassifierFunc) *TurnRuleManager {
	return &TurnRuleManager{
		turns:      make(map[string]turnRuleRecord, 128),
		kv:         kv,
		classifier: classifier,
		now:        time.Now,
	}
}

// SetClassifier installs or replaces the semantic intent classifier function.
func (m *TurnRuleManager) SetClassifier(fn ClassifierFunc) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.classifier = fn
	m.mu.Unlock()
}

// Evaluate computes the active routing Rule and RuleTrace for a request.
// Pause rules are ALWAYS evaluated first on every request.
func (m *TurnRuleManager) Evaluate(
	ctx context.Context,
	g *routegroup.Group,
	sessionKey string,
	in routegroup.MatchInput,
	sig TurnSignal,
	dry bool,
) (*routegroup.Rule, *routegroup.RuleTrace, bool /*windowEnded*/) {
	if g == nil {
		return nil, nil, false
	}
	rt := &routegroup.RuleTrace{}
	// Manual routing suspends automatic routing rules while preserving their config.
	if g.EffectiveRouting() == "manual" {
		return nil, rt, false
	}

	// 1. Always evaluate Pause rules on every single request.
	paused := routegroup.PausedOut(g, in)
	if len(paused) > 0 {
		rt.PausedMembers = paused
	}

	prev, hasPrev := m.getTurn(g.ID, sessionKey)
	windowEnded := false

	// Check if previous turn used a time-window rule that is no longer active.
	if hasPrev && prev.WindowBased && prev.Rule != nil && prev.Rule.Window != nil && !prev.Rule.Window.ActiveAt(in.Now) {
		windowEnded = true
		rt.Ended = true
	}

	// 2. Same-turn lock reuse with 3 controlled mid-turn exceptions (Grown, Step-Up, Step-Down).
	if sig.SameTurn && hasPrev && !windowEnded {
		// Exception A: Context overflow (Grown) -> re-evaluate rules for larger window.
		if sig.ActiveWindow > 0 && in.PromptTokens > int64(sig.ActiveWindow) {
			rt.Grown = true
		} else if stepReason := detectStepUpReason(sig); stepReason != "" && !prev.SteppedUp {
			// Exception B: Stuck / repeated / critical -> escalate to StepUp rule.
			if upRule, upIdx := findStepUpRule(g, prev.Rule); upRule != nil {
				rt.Step = stepReason
				rt.RuleID = upRule.ID
				rt.RuleName = upRule.Name
				rt.Effort = upRule.Effort
				if !dry {
					m.saveTurn(g.ID, sessionKey, turnRuleRecord{
						Rule:        upRule,
						RuleIndex:   upIdx,
						WindowBased: upRule.Window != nil,
						SteppedUp:   true,
						SteppedDown: prev.SteppedDown,
						UpdatedAt:   m.now(),
					})
				}
				return upRule, rt, false
			}
		} else if sig.Settled && !prev.SteppedDown && shouldStepDown(sig) {
			// Exception C: Settled & cost-aware Step-Down (at most once per turn to avoid oscillation).
			if downRule, downIdx := findStepDownRule(g, prev.Rule); downRule != nil {
				rt.Down = true
				rt.RuleID = downRule.ID
				rt.RuleName = downRule.Name
				rt.Effort = downRule.Effort
				if !dry {
					m.saveTurn(g.ID, sessionKey, turnRuleRecord{
						Rule:        downRule,
						RuleIndex:   downIdx,
						WindowBased: downRule.Window != nil,
						SteppedUp:   prev.SteppedUp,
						SteppedDown: true,
						UpdatedAt:   m.now(),
					})
				}
				return downRule, rt, false
			}
		} else {
			// Hold locked turn rule!
			rt.Held = true
			if prev.Rule != nil {
				rt.RuleID = prev.Rule.ID
				rt.RuleName = prev.Rule.Name
				rt.Effort = prev.Rule.Effort
			}
			rt.Intent = prev.Intent
			rt.IntentConf = prev.IntentConf
			rt.ClassifierUsed = prev.Classifier
			return prev.Rule, rt, false
		}
	}

	// 3. New turn (or Grown re-evaluation): first try deterministic rules.
	matched, idx := routegroup.MatchRule(g, in)

	// 4. If no deterministic rule matched and group defines Intent rules + Classifier, run classifier chain.
	if matched == nil && !dry && routegroup.HasIntentRules(g) && strings.TrimSpace(g.Classifier) != "" && strings.TrimSpace(in.Intent) == "" {
		if label, conf, used, ok := m.classifyWithFallback(ctx, g, in); ok {
			in.Intent = label
			in.IntentConf = conf
			rt.Intent = label
			rt.IntentConf = conf
			rt.ClassifierUsed = used
			matched, idx = routegroup.MatchRule(g, in)
		}
	}

	// 5. Cross-turn cache vs rule tradeoff (Stay / Left) when previous turn has warm cache
	// and new rule is not strictly stronger (higher Rank) than previous rule.
	if !sig.SameTurn && !windowEnded && hasPrev && prev.Rule != nil && matched != nil && sig.CachedTokens >= cacheWorthTokens {
		if matched.Rank <= prev.Rule.Rank && prev.Rule.ID != matched.ID {
			if estimateStayCheaper(sig) {
				rt.Stay = true
				rt.RuleID = prev.Rule.ID
				rt.RuleName = prev.Rule.Name
				rt.Effort = prev.Rule.Effort
				return prev.Rule, rt, false
			}
			rt.Left = true
		}
	}

	if matched != nil {
		rt.RuleID = matched.ID
		rt.RuleName = matched.Name
		rt.Effort = matched.Effort
	}
	if !dry && sessionKey != "" {
		m.saveTurn(g.ID, sessionKey, turnRuleRecord{
			Rule:        matched,
			RuleIndex:   idx,
			WindowBased: matched != nil && matched.Window != nil,
			Intent:      rt.Intent,
			IntentConf:  rt.IntentConf,
			Classifier:  rt.ClassifierUsed,
			UpdatedAt:   m.now(),
		})
	}
	return matched, rt, windowEnded
}

func (m *TurnRuleManager) classifyWithFallback(ctx context.Context, g *routegroup.Group, in routegroup.MatchInput) (label string, conf float64, used string, ok bool) {
	m.mu.RLock()
	fn := m.classifier
	m.mu.RUnlock()
	if fn == nil {
		return "", 0, "", false
	}
	labels := routegroup.IntentLabels(g)
	if len(labels) == 0 {
		return "", 0, "", false
	}
	chain := make([]string, 0, 1+len(g.ClassifierMore))
	if c := strings.TrimSpace(g.Classifier); c != "" {
		chain = append(chain, c)
	}
	for _, more := range g.ClassifierMore {
		if c := strings.TrimSpace(more); c != "" {
			chain = append(chain, c)
		}
	}

	for _, ref := range chain {
		cCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
		out, err := fn(cCtx, ClassifierInput{
			ClassifierRef: ref,
			Labels:        labels,
			Prompt:        in.UserText,
			SystemPrompt:  g.ClassifyPrompt,
			HasImage:      in.HasImage,
			ClassifyImage: g.ClassifyImage,
		})
		cancel()
		if err != nil {
			// Invalid answer format must NOT burn money retrying next classifier.
			if errors.Is(err, ErrClassifierInvalidAnswer) {
				return "", 0, ref, false
			}
			// Transient upstream error (429/5xx/timeout) fails over to ClassifierMore.
			continue
		}
		if out.Label == "" {
			return "", 0, ref, false
		}
		if out.Confidence > 0 && out.Confidence < g.ConfidenceThreshold() {
			return out.Label, out.Confidence, ref, false
		}
		return out.Label, out.Confidence, ref, true
	}
	return "", 0, "", false
}

func detectStepUpReason(sig TurnSignal) string {
	switch {
	case sig.CriticalError:
		return "critical"
	case sig.RepeatedError:
		return "repeated"
	case sig.Stalled:
		return "stalled"
	default:
		return ""
	}
}

func findStepUpRule(g *routegroup.Group, current *routegroup.Rule) (*routegroup.Rule, int) {
	curRank := 0
	if current != nil {
		curRank = current.Rank
	}
	bestIdx := -1
	var best *routegroup.Rule
	for i := range g.Rules {
		r := g.Rules[i]
		if r.Pause || r.Disabled || len(r.Members) == 0 {
			continue
		}
		if r.StepUp || r.Rank > curRank {
			if best == nil || r.Rank > best.Rank {
				cp := r.Clone()
				best = &cp
				bestIdx = i
			}
		}
	}
	return best, bestIdx
}

func findStepDownRule(g *routegroup.Group, current *routegroup.Rule) (*routegroup.Rule, int) {
	curRank := 0
	if current != nil {
		curRank = current.Rank
	}
	bestIdx := -1
	var best *routegroup.Rule
	for i := range g.Rules {
		r := g.Rules[i]
		if r.Pause || r.Disabled || len(r.Members) == 0 {
			continue
		}
		if r.StepDown || (curRank > 0 && r.Rank < curRank) {
			if best == nil || r.Rank < best.Rank {
				cp := r.Clone()
				best = &cp
				bestIdx = i
			}
		}
	}
	return best, bestIdx
}

func shouldStepDown(sig TurnSignal) bool {
	if sig.ActiveCost <= 0 || sig.WeakCost <= 0 {
		return sig.Settled
	}
	// Compare estimated cost of staying on strong model with warm cache vs rebuilding cache on weak model.
	stayCost := float64(sig.CachedTokens)*sig.ActiveCost*0.1 + 2000*sig.ActiveCost
	rebuildCost := float64(sig.CachedTokens)*sig.WeakCost + 2000*sig.WeakCost
	return rebuildCost < stayCost
}

func estimateStayCheaper(sig TurnSignal) bool {
	if sig.ActiveCost <= 0 || sig.WeakCost <= 0 {
		return true // default to preserving warm cache when prices are unavailable
	}
	stayCost := float64(sig.CachedTokens)*sig.ActiveCost*0.1 + 1500*sig.ActiveCost
	switchCost := float64(sig.CachedTokens)*sig.WeakCost + 1500*sig.WeakCost
	return stayCost <= switchCost
}

func (m *TurnRuleManager) getTurn(groupID, sessionKey string) (turnRuleRecord, bool) {
	if m == nil || groupID == "" || sessionKey == "" {
		return turnRuleRecord{}, false
	}
	k := fmt.Sprintf("%s|%s", groupID, sessionKey)
	now := m.now()
	m.mu.RLock()
	rec, ok := m.turns[k]
	kv := m.kv
	m.mu.RUnlock()
	if ok && now.Sub(rec.UpdatedAt) <= turnRuleTTL {
		return rec, true
	}
	if kv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		raw, found, err := kv.Get(ctx, "rg:turn:"+k)
		cancel()
		if err == nil && found && raw != "" {
			var remote turnRuleRecord
			if json.Unmarshal([]byte(raw), &remote) == nil && now.Sub(remote.UpdatedAt) <= turnRuleTTL {
				m.mu.Lock()
				m.turns[k] = remote
				m.mu.Unlock()
				return remote, true
			}
		}
	}
	return turnRuleRecord{}, false
}

func (m *TurnRuleManager) saveTurn(groupID, sessionKey string, rec turnRuleRecord) {
	if m == nil || groupID == "" || sessionKey == "" {
		return
	}
	k := fmt.Sprintf("%s|%s", groupID, sessionKey)
	m.mu.Lock()
	if len(m.turns) >= maxTurnRules {
		var oldestKey string
		var oldestTime time.Time
		for tk, tv := range m.turns {
			if oldestKey == "" || tv.UpdatedAt.Before(oldestTime) {
				oldestKey = tk
				oldestTime = tv.UpdatedAt
			}
		}
		if oldestKey != "" {
			delete(m.turns, oldestKey)
		}
	}
	m.turns[k] = rec
	kv := m.kv
	m.mu.Unlock()
	if kv != nil {
		if raw, err := json.Marshal(rec); err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
			_ = kv.Set(ctx, "rg:turn:"+k, string(raw), turnRuleTTL)
			cancel()
		}
	}
}
