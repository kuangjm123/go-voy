package routegroup

import (
	"testing"
	"time"
)

func TestValidateDAGAndCycleDetection(t *testing.T) {
	groups := map[string]*Group{
		"root": {ID: "root", Members: []string{"group/mid", "openai/gpt-5"}},
		"mid":  {ID: "mid", Members: []string{"group/leaf"}},
		"leaf": {ID: "leaf", Members: []string{"deepseek/deepseek-chat"}},
	}
	if err := ValidateDAG(groups); err != nil {
		t.Fatalf("expected valid DAG, got %v", err)
	}
	// Introduce cycle: leaf -> root
	groups["leaf"].Members = append(groups["leaf"].Members, "group/root")
	if err := ValidateDAG(groups); err == nil {
		t.Fatalf("expected cycle error, got nil")
	}
}

func TestTimeWindowOvernightAndZone(t *testing.T) {
	w := &TimeWindow{
		Days:  []int{int(time.Monday)},
		Start: "23:00",
		End:   "02:00",
		Zone:  "Asia/Shanghai",
	}
	sh, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Skipf("tzdata unavailable: %v", err)
	}
	// Tuesday 01:00 CST belongs to Monday's overnight window [23:00, 02:00)
	tue01 := time.Date(2026, 12, 22, 1, 0, 0, 0, sh) // Tuesday
	if !w.ActiveAt(tue01) {
		t.Fatalf("expected Tuesday 01:00 to match Monday 23:00-02:00 overnight window")
	}
	tue03 := time.Date(2026, 12, 22, 3, 0, 0, 0, sh)
	if w.ActiveAt(tue03) {
		t.Fatalf("expected Tuesday 03:00 NOT to match Monday 23:00-02:00 window")
	}
}

func TestPauseAndRoutingRules(t *testing.T) {
	g := &Group{
		ID:      "dev",
		Members: []string{"openai/gpt-5", "deepseek/deepseek-chat"},
		Rules: []Rule{
			{
				ID:            "pause-prod-folder",
				Pause:         true,
				Folders:       []string{"/secret"},
				ExceptFolders: []string{"/secret/sandbox"},
				Members:       []string{"deepseek/deepseek-chat"},
			},
			{
				ID:        "big-prompt",
				MinTokens: 50000,
				Members:   []string{"openai/gpt-5"},
			},
		},
	}
	paused := PausedOut(g, MatchInput{Folder: "/secret/app"})
	if paused["deepseek/deepseek-chat"] == "" {
		t.Fatalf("expected deepseek paused in /secret/app")
	}
	notPaused := PausedOut(g, MatchInput{Folder: "/secret/sandbox/demo"})
	if len(notPaused) != 0 {
		t.Fatalf("expected except_folders to exempt /secret/sandbox/demo, got %+v", notPaused)
	}

	r, idx := MatchRule(g, MatchInput{PromptTokens: 60000})
	if r == nil || idx != 1 || r.ID != "big-prompt" {
		t.Fatalf("expected big-prompt rule, got r=%+v idx=%d", r, idx)
	}
}

func TestSameVersionAndDiffAndTransitionStamps(t *testing.T) {
	g1 := Group{
		ID:      "g1",
		Routing: "smart",
		Members: []string{"a/m1", "b/m2"},
	}
	g2 := g1.Clone()
	g2.Disabled = true
	g2.Pinned = true
	g2.First = "a/k1"
	if !SameVersion(g1, g2) {
		t.Fatalf("runtime toggle fields should not create a new config version")
	}

	g3 := g1.Clone()
	g3.Members = []string{"c/m3", "a/m1", "b/m2"}
	if SameVersion(g1, g3) {
		t.Fatalf("member change should be detected as new version")
	}
	diffs := DiffGroup(g1, g3)
	if len(diffs) == 0 {
		t.Fatalf("expected non-empty diff")
	}

	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	ApplyTransitionStamps(&g1, &g3, now)
	if !g3.BehindAt["a/m1"].Equal(now) || !g3.BehindAt["b/m2"].Equal(now) {
		t.Fatalf("expected BehindAt stamped for shifted members, got %+v", g3.BehindAt)
	}
}

func TestLookupGroupAndDraft(t *testing.T) {
	groups := map[string]*Group{
		"shared": {ID: "shared", ListedAs: "smart-coder", Former: []string{"legacy-coder"}, Family: "claude"},
		"teamA":  {ID: "shared", TeamID: "team-a", ListedAs: "smart-coder"},
	}
	// Team-scoped takes precedence for team-a
	g, src := LookupGroup(groups, "team-a", "smart-coder")
	if g == nil || g.TeamID != "team-a" || src != "listed_as" {
		t.Fatalf("expected team-a group via listed_as, got g=%+v src=%q", g, src)
	}
	// Former alias works for platform user
	g2, src2 := LookupGroup(groups, "", "legacy-coder")
	if g2 == nil || g2.ID != "shared" || src2 != "former" {
		t.Fatalf("expected shared group via former, got g=%+v src=%q", g2, src2)
	}
	// Natural language draft
	dr := DraftFromNaturalLanguage(DraftRequest{
		Prompt:          "省钱优先，夜间错峰，含图片走多模态并开启复核",
		AvailableModels: []string{"deepseek/deepseek-chat", "anthropic/claude-sonnet-4-5"},
	})
	if dr.Group.Routing != "cheapest" || dr.Group.Review == "" || len(dr.Group.Rules) < 2 {
		t.Fatalf("unexpected draft result: %+v", dr.Group)
	}
}
