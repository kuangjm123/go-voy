package routegroup

import (
	"fmt"
	"strings"
)

// Template is a ready-to-use routing group preset.
type Template struct {
	ID          string `json:"id"`
	Title       string `json:"title"`
	Description string `json:"description"`
	Category    string `json:"category"`
	Group       Group  `json:"group"`
}

func intPtr(v int) *int    { return &v }
func boolPtr(v bool) *bool { return &v }

// BuiltInTemplates returns curated production routing group templates.
func BuiltInTemplates() []Template {
	return []Template{
		{
			ID:          "smart-coding-pool",
			Title:       "智能编码高可用池 (Smart + 缓存亲和 + 沉底)",
			Description: "多渠道自动均衡，开启会话缓存亲和、429 限流沉底与 60s 耐心退避，适合 Claude Code / Cursor / Codex。",
			Category:    "coding",
			Group: Group{
				ID:         "coding-smart",
				Name:       "智能编码池",
				ListedAs:   "group/coding-smart",
				Routing:    "smart",
				Affinity:   AffinityAuto,
				Sink:       true,
				Patience:   intPtr(60),
				FirstToken: 20,
				Members:    []string{"anthropic/claude-sonnet-4-5", "openai/gpt-5", "deepseek/deepseek-chat"},
			},
		},
		{
			ID:          "cost-optimizer",
			Title:       "实时成本最优 (Cheapest + 长上下文分流)",
			Description: "实时结合 models.dev 单价与峰谷倍率选最便宜模型，长对话自动切换大窗口模型。",
			Category:    "cost",
			Group: Group{
				ID:       "cost-saver",
				Name:     "成本最优路由",
				ListedAs: "group/cost-saver",
				Routing:  "cheapest",
				Affinity: AffinityAuto,
				Sink:     true,
				Patience: intPtr(45),
				Members:  []string{"deepseek/deepseek-chat", "openai/gpt-4o-mini", "anthropic/claude-sonnet-4-5"},
				Rules: []Rule{
					{
						ID:        "long-context",
						Name:      "超长上下文走大窗口模型",
						MinTokens: 120000,
						Rank:      10,
						Members:   []string{"anthropic/claude-sonnet-4-5", "google/gemini-2.5-pro"},
					},
				},
			},
		},
		{
			ID:          "fastest-ttft",
			Title:       "极速首字响应 (Fastest + 12s 首字切换)",
			Description: "按衰减 TTFT + 200 Token 耗时 1.1x 分带选最快节点，首字超 12s 无感切换备用渠道。",
			Category:    "latency",
			Group: Group{
				ID:         "fast-lane",
				Name:       "极速响应组",
				ListedAs:   "group/fast-lane",
				Routing:    "fastest",
				Affinity:   AffinityTurn,
				Sink:       true,
				FirstToken: 12,
				Patience:   intPtr(30),
				Members:    []string{"openai/gpt-4o-mini", "deepseek/deepseek-chat"},
			},
		},
		{
			ID:          "free-first-backup",
			Title:       "免费优先 + 付费兜底 (FreeFirst)",
			Description: "优先消耗免费/自托管模型，失败或限流时无缝回退至付费云端模型。",
			Category:    "cost",
			Group: Group{
				ID:       "free-with-backup",
				Name:     "免费优先付费兜底",
				ListedAs: "group/free-with-backup",
				Routing:  "free_first",
				Affinity: AffinityAuto,
				Sink:     true,
				Patience: intPtr(60),
				Members:  []string{"ollama/llama3.2", "deepseek/deepseek-chat", "openai/gpt-4o"},
			},
		},
		{
			ID:          "offpeak-deepseek-saver",
			Title:       "错峰夜间省钱 (Pause 规则 + 峰谷降权)",
			Description: "工作日高峰时段自动摘除高价/限流渠道或切换便宜模型，夜间自动启用低谷主力渠道。",
			Category:    "cost",
			Group: Group{
				ID:       "offpeak-saver",
				Name:     "错峰省钱路由",
				ListedAs: "group/offpeak-saver",
				Routing:  "cheapest",
				Affinity: AffinityAuto,
				Sink:     true,
				Members:  []string{"deepseek/deepseek-chat", "openai/gpt-4o-mini"},
				Rules: []Rule{
					{
						ID:      "night-deepseek",
						Name:    "北京时间夜间谷价优先 DeepSeek",
						Window:  &TimeWindow{Start: "00:30", End: "08:30", Zone: "Asia/Shanghai"},
						Members: []string{"deepseek/deepseek-chat"},
					},
				},
			},
		},
		{
			ID:          "weighted-ab-traffic",
			Title:       "平滑加权灰度分流 (Weighted SWRR)",
			Description: "按 7:3 平滑加权分发流量，搭配会话亲和与权重自动补偿，适合模型 A/B 评测与平滑切量。",
			Category:    "traffic",
			Group: Group{
				ID:       "weighted-ab",
				Name:     "加权灰度组",
				ListedAs: "group/weighted-ab",
				Routing:  "weighted",
				Affinity: AffinitySession,
				Members:  []string{"openai/gpt-5", "anthropic/claude-sonnet-4-5"},
				Weights: map[string]float64{
					"openai/gpt-5":                7.0,
					"anthropic/claude-sonnet-4-5": 3.0,
				},
			},
		},
		{
			ID:          "advisor-review-coding",
			Title:       "强模型终答复核 (Advisor Gate + 意图分流)",
			Description: "日常任务走高性价比模型，复杂架构/卡死自动升级强模型，并由强模型对多步工具调用后的最终答案把关。",
			Category:    "quality",
			Group: Group{
				ID:         "reviewed-agent",
				Name:       "强模型把关组",
				ListedAs:   "group/reviewed-agent",
				Routing:    "smart",
				Affinity:   AffinityAuto,
				Sink:       true,
				Review:     "anthropic/claude-opus-4-6",
				IntentSure: 0.4,
				Members:    []string{"deepseek/deepseek-chat", "anthropic/claude-sonnet-4-5"},
				Rules: []Rule{
					{
						ID:       "vision-rule",
						Name:     "含图片走多模态模型",
						HasImage: boolPtr(true),
						Rank:     5,
						Members:  []string{"anthropic/claude-sonnet-4-5", "openai/gpt-4o"},
					},
					{
						ID:      "complex-stepup",
						Name:    "复杂或卡死升级强模型",
						Words:   []string{"架构", "重构", "security", "architecture", "refactor"},
						Rank:    20,
						StepUp:  true,
						Members: []string{"anthropic/claude-opus-4-6", "openai/gpt-5"},
					},
				},
			},
		},
	}
}

// DraftRequest describes a natural-language request to generate a RouteGroup draft.
type DraftRequest struct {
	Prompt          string   `json:"prompt"`
	TeamID          string   `json:"team_id,omitempty"`
	AvailableModels []string `json:"available_models,omitempty"`
}

// DraftResult contains the synthesized Group draft and human-readable explanation.
type DraftResult struct {
	Group       Group    `json:"group"`
	Explanation []string `json:"explanation"`
}

// DraftFromNaturalLanguage synthesizes a valid RouteGroup draft from a Chinese/English
// natural-language description and the workspace's available "provider/model" list.
func DraftFromNaturalLanguage(req DraftRequest) DraftResult {
	text := strings.TrimSpace(req.Prompt)
	lower := strings.ToLower(text)

	g := Group{
		ID:       "draft-group",
		TeamID:   strings.TrimSpace(req.TeamID),
		Name:     "智能草稿路由组",
		Routing:  "smart",
		Affinity: AffinityAuto,
		Sink:     true,
		Patience: intPtr(DefaultPatienceSeconds),
	}
	var notes []string

	// 1. Infer strategy from prompt keywords
	switch {
	case containsAny(lower, "最便宜", "省钱", "低成本", "cheapest", "cost"):
		g.Routing = "cheapest"
		g.ID = "cost-smart"
		g.Name = "成本优先路由组"
		notes = append(notes, "识别到成本敏感需求，已选择 cheapest（实时比价含峰谷倍率）策略")
	case containsAny(lower, "最快", "低延迟", "首字", "fastest", "latency", "ttft"):
		g.Routing = "fastest"
		g.ID = "fast-smart"
		g.Name = "极速响应路由组"
		g.FirstToken = 12
		notes = append(notes, "识别到低延迟需求，已选择 fastest 策略并开启 12s 首字超时切换")
	case containsAny(lower, "免费", "白嫖", "free"):
		if containsAny(lower, "过期", "签到", "expiring") {
			g.Routing = "free_expiring"
		} else {
			g.Routing = "free_first"
		}
		g.ID = "free-first"
		g.Name = "免费优先路由组"
		notes = append(notes, fmt.Sprintf("识别到免费额度优先需求，已选择 %s 策略", g.Routing))
	case containsAny(lower, "权重", "比例", "灰度", "a/b", "weighted"):
		g.Routing = "weighted"
		g.ID = "weighted-group"
		g.Name = "加权分流路由组"
		notes = append(notes, "识别到比例分流需求，已选择 weighted (NGINX SWRR) 策略")
	case containsAny(lower, "轮询", "平均", "rotate", "round"):
		g.Routing = "rotate"
		g.ID = "rotate-group"
		g.Name = "轮询路由组"
		notes = append(notes, "识别到均衡轮询需求，已选择 rotate 策略")
	case containsAny(lower, "耗尽", "单号", "缓存", "drain"):
		g.Routing = "drain"
		g.ID = "drain-cache"
		g.Name = "单号耗尽保缓存组"
		notes = append(notes, "识别到单号保缓存需求，已选择 drain 策略")
	case containsAny(lower, "顺序", "主备", "降级", "ordered", "fallback"):
		g.Routing = "ordered"
		g.ID = "ordered-fallback"
		g.Name = "主备顺序降级组"
		notes = append(notes, "识别到主备顺序降级需求，已选择 ordered 策略")
	case containsAny(lower, "小窗口", "短对话", "small"):
		g.Routing = "small_first"
		g.ID = "small-first"
		g.Name = "小窗口优先路由组"
		notes = append(notes, "识别到上下文分级需求，已选择 small_first 策略")
	default:
		notes = append(notes, "采用默认 smart 智能均衡策略（自动结合余量、重置时间与防抖）")
	}

	// 2. Infer affinity mode
	switch {
	case containsAny(lower, "严格锁定", "strict"):
		g.Affinity = AffinityStrict
		notes = append(notes, "开启 strict 严格会话锁定")
	case containsAny(lower, "整会话", "session"):
		g.Affinity = AffinitySession
		notes = append(notes, "开启 session 整会话亲和")
	case containsAny(lower, "不亲和", "关闭亲和", "no affinity", "affinity off"):
		g.Affinity = AffinityOff
		notes = append(notes, "关闭会话亲和（每次请求独立选路）")
	}

	// 3. Pick members mentioned in prompt or fall back to available models
	var chosen []string
	for _, m := range req.AvailableModels {
		lm := strings.ToLower(m)
		parts := strings.SplitN(lm, "/", 2)
		if strings.Contains(lower, lm) || (len(parts) == 2 && len(parts[1]) >= 4 && strings.Contains(lower, parts[1])) {
			chosen = append(chosen, m)
		}
	}
	if len(chosen) == 0 {
		limit := len(req.AvailableModels)
		if limit > 4 {
			limit = 4
		}
		chosen = append(chosen, req.AvailableModels[:limit]...)
	}
	if len(chosen) == 0 {
		chosen = []string{"deepseek/deepseek-chat", "openai/gpt-4o"}
		notes = append(notes, "当前未检测到可用模型，已填入示例成员（保存前请替换为实际已配置的提供方/模型）")
	}
	g.Members = chosen
	g.ListedAs = GroupMemberPrefix + g.ID

	// 4. Optional rules from prompt
	if containsAny(lower, "夜间", "错峰", "谷价", "night", "off-peak") {
		g.Rules = append(g.Rules, Rule{
			ID:      "offpeak-night",
			Name:    "夜间低谷时段规则",
			Window:  &TimeWindow{Start: "00:30", End: "08:30", Zone: "Asia/Shanghai"},
			Members: []string{chosen[0]},
		})
		notes = append(notes, "已添加 00:30–08:30 (Asia/Shanghai) 错峰时段规则")
	}
	if containsAny(lower, "图片", "视觉", "多模态", "image", "vision") {
		g.Rules = append(g.Rules, Rule{
			ID:       "vision",
			Name:     "图片请求路由",
			HasImage: boolPtr(true),
			Members:  []string{chosen[len(chosen)-1]},
		})
		notes = append(notes, "已添加含图片请求的视觉路由规则")
	}
	if containsAny(lower, "长上下文", "超长", "long context", "100k", "200k") {
		g.Rules = append(g.Rules, Rule{
			ID:        "long-ctx",
			Name:      "长上下文路由",
			MinTokens: 100000,
			Rank:      10,
			Members:   []string{chosen[len(chosen)-1]},
		})
		notes = append(notes, "已添加 >100k tokens 长上下文分流规则")
	}
	if containsAny(lower, "复核", "把关", "审查", "review", "advisor") && len(chosen) > 0 {
		g.Review = chosen[len(chosen)-1]
		notes = append(notes, fmt.Sprintf("已启用强模型终答复核 (Review=%s)", g.Review))
	}
	if containsAny(lower, "排队", "不溢出", "wait_full", "waitfull") {
		g.WaitFull = true
		notes = append(notes, "已开启 WaitFull 满载排队，避免并发突发消耗备用额度")
	}

	return DraftResult{
		Group:       g,
		Explanation: notes,
	}
}

func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}
