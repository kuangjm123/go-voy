package routegroup

import "time"

// WeighedSeat captures one candidate's ranking state during decision time.
type WeighedSeat struct {
	Member       string  `json:"member"`
	Provider     string  `json:"provider"`
	Model        string  `json:"model"`
	Cluster      string  `json:"cluster,omitempty"`
	CredentialID string  `json:"credential_id,omitempty"`
	Bucket       string  `json:"bucket"` // ready | busy | resting | credits_last | lack | lack_resting | gone | paused | off | aside
	Reason       string  `json:"reason,omitempty"`
	Weight       float64 `json:"weight,omitempty"`
	Cost         float64 `json:"cost,omitempty"`
	PeakApplied  bool    `json:"peak_applied,omitempty"`
	TTFTMs       float64 `json:"ttft_ms,omitempty"`
	TPS          float64 `json:"tps,omitempty"`
	Window       int     `json:"window,omitempty"`
	SunkSeq      uint64  `json:"sunk_seq,omitempty"`
	RestUntil    string  `json:"rest_until,omitempty"`
}

// RuleTrace records how Pause & Turn-level rules/classifier affected a request.
type RuleTrace struct {
	RuleID         string            `json:"rule_id,omitempty"`
	RuleName       string            `json:"rule_name,omitempty"`
	PausedMembers  map[string]string `json:"paused_members,omitempty"`
	Held           bool              `json:"held,omitempty"`   // reused turn-locked rule
	Grown          bool              `json:"grown,omitempty"`  // re-evaluated due to context growth
	Step           string            `json:"step,omitempty"`   // step-up trigger: repeated | critical | stalled
	Down           bool              `json:"down,omitempty"`   // cost-aware step-down applied
	Stay           bool              `json:"stay,omitempty"`   // stayed on hot-cache previous model
	Left           bool              `json:"left,omitempty"`   // switched despite warm cache
	Ended          bool              `json:"ended,omitempty"`  // previous time-window rule ended, broke affinity
	Intent         string            `json:"intent,omitempty"` // classifier label
	IntentConf     float64           `json:"intent_conf,omitempty"`
	ClassifierUsed string            `json:"classifier_used,omitempty"`
	Effort         string            `json:"effort,omitempty"`
}

// AffinityTrace records how session/turn affinity reordered or kept a seat.
type AffinityTrace struct {
	Mode       AffinityMode `json:"mode,omitempty"`
	SessionKey string       `json:"session_key,omitempty"`
	Hit        bool         `json:"hit,omitempty"`
	KeptKey    string       `json:"kept_key,omitempty"`
	PickedKey  string       `json:"picked_key,omitempty"`
	Reason     string       `json:"reason,omitempty"` // turn_hold | warm_cache | session | strict | invalidated_routed_at | invalidated_behind_at | cold | window_ended
	CacheReads int64        `json:"cache_reads,omitempty"`
	HourCache  bool         `json:"hour_cache,omitempty"`
}

// TryRecord records one candidate execution attempt in a RouteTrace.
type TryRecord struct {
	Attempt        int    `json:"attempt"`
	Round          int    `json:"round,omitempty"` // patience retry round (0 = initial)
	Member         string `json:"member"`
	Provider       string `json:"provider"`
	Model          string `json:"model"`
	CredentialID   string `json:"credential_id,omitempty"`
	StatusCode     int    `json:"status_code,omitempty"`
	LatencyMs      int64  `json:"latency_ms,omitempty"`
	TTFTMs         int64  `json:"ttft_ms,omitempty"`
	FailureKind    string `json:"failure_kind,omitempty"` // fail_auth | fail_rate | fail_quota | fail_credit | fail_overloaded | first_token_timeout | review_redo | ...
	Error          string `json:"error,omitempty"`
	RestApplied    string `json:"rest_applied,omitempty"`
	SinkApplied    bool   `json:"sink_applied,omitempty"`
	LaneOverflowed bool   `json:"lane_overflowed,omitempty"`
	ReviewVerdict  string `json:"review_verdict,omitempty"` // APPROVE | REDO | FAIL_OPEN
}

// RouteTrace is the white-box observability record emitted at decision time
// (never reconstructed post-hoc). Stored in ring buffer (60) for SSE Live Trace
// and 7-day store for Replay.
type RouteTrace struct {
	Seq            uint64         `json:"seq"`
	TraceID        string         `json:"trace_id"`
	RequestUUID    string         `json:"request_uuid,omitempty"`
	NodeID         string         `json:"node_id,omitempty"`
	TeamID         string         `json:"team_id,omitempty"`
	VirtualKeyID   string         `json:"virtual_key_id,omitempty"`
	GroupID        string         `json:"group_id"`
	MatchSource    string         `json:"match_source,omitempty"`
	RequestedModel string         `json:"requested_model"`
	Strategy       string         `json:"strategy"`
	OccurredAt     time.Time      `json:"occurred_at"`
	Agent          string         `json:"agent,omitempty"`
	Folder         string         `json:"folder,omitempty"`
	PromptTokens   int64          `json:"prompt_tokens,omitempty"`
	HasImage       bool           `json:"has_image,omitempty"`
	HasTools       bool           `json:"has_tools,omitempty"`
	Compact        bool           `json:"compact,omitempty"`
	Streamed       bool           `json:"streamed,omitempty"`
	Rule           *RuleTrace     `json:"rule,omitempty"`
	Affinity       *AffinityTrace `json:"affinity,omitempty"`
	Order          []WeighedSeat  `json:"order,omitempty"`
	Tries          []TryRecord    `json:"tries,omitempty"`
	SelectedMember string         `json:"selected_member,omitempty"`
	SelectedModel  string         `json:"selected_model,omitempty"`
	PatienceRounds int            `json:"patience_rounds,omitempty"`
	PatienceWaitMs int64          `json:"patience_wait_ms,omitempty"`
	Success        bool           `json:"success"`
	FinalStatus    int            `json:"final_status,omitempty"`
	FinalError     string         `json:"final_error,omitempty"`
}

// DryRunResult is returned by PlanGroup(draft) using side-effect-free routes.Peek.
type DryRunResult struct {
	GroupID       string        `json:"group_id"`
	Strategy      string        `json:"strategy"`
	EffectiveTime string        `json:"effective_time"`
	Matched       []string      `json:"matched,omitempty"`
	Rule          *RuleTrace    `json:"rule,omitempty"`
	Order         []WeighedSeat `json:"order"`
	Skipped       []WeighedSeat `json:"skipped,omitempty"`
}

// ReplayItem represents one historical request re-simulated against a candidate Group draft.
type ReplayItem struct {
	TraceID        string    `json:"trace_id"`
	OccurredAt     time.Time `json:"occurred_at"`
	PromptTokens   int64     `json:"prompt_tokens,omitempty"`
	OriginalMember string    `json:"original_member,omitempty"`
	OriginalRule   string    `json:"original_rule,omitempty"`
	NewMember      string    `json:"new_member,omitempty"`
	NewRule        string    `json:"new_rule,omitempty"`
	Changed        bool      `json:"changed"`
	Unsure         string    `json:"unsure,omitempty"` // "" | "intent" | "words" | "folder"
}

// ReplayResult aggregates up to 300 historical traces over the past 7 days.
type ReplayResult struct {
	GroupID      string         `json:"group_id"`
	TotalTraces  int            `json:"total_traces"`
	ChangedCount int            `json:"changed_count"`
	UnsureCount  int            `json:"unsure_count"`
	OriginalDist map[string]int `json:"original_dist"`
	NewDist      map[string]int `json:"new_dist"`
	Items        []ReplayItem   `json:"items"`
}
