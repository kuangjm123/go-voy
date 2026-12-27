package aigwfilter

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"go-voy/pkg/aigw"
	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/routegroup"
	rgruntime "go-voy/pkg/routegroup/runtime"
	"go-voy/pkg/routes"
)

type parsedBodyHints struct {
	HasImage        bool
	HasTools        bool
	Compact         bool
	SameTurn        bool
	ToolResultCount int
	StepCount       int
	UserText        string
	TranscriptText  string
	TurnID          string
}

func extractBodyHints(body []byte) parsedBodyHints {
	var h parsedBodyHints
	if len(body) == 0 {
		return h
	}
	var raw map[string]any
	if json.Unmarshal(body, &raw) != nil {
		return h
	}
	if tools, ok := raw["tools"].([]any); ok && len(tools) > 0 {
		h.HasTools = true
	}
	if msgs, ok := raw["messages"].([]any); ok && len(msgs) > 0 {
		h.StepCount = len(msgs)
		var lastUser string
		var transcript strings.Builder
		for i, m := range msgs {
			mm, ok := m.(map[string]any)
			if !ok {
				continue
			}
			role, _ := mm["role"].(string)
			roleLow := strings.ToLower(role)
			if roleLow == "tool" {
				h.ToolResultCount++
			}
			// Anthropic tool_result inside user content blocks
			if blocks, ok := mm["content"].([]any); ok {
				for _, b := range blocks {
					bm, ok := b.(map[string]any)
					if !ok {
						continue
					}
					bt, _ := bm["type"].(string)
					switch strings.ToLower(bt) {
					case "image", "image_url", "input_image":
						h.HasImage = true
					case "tool_result":
						h.ToolResultCount++
						if i == len(msgs)-1 {
							h.SameTurn = true
						}
					case "text", "input_text":
						if txt, _ := bm["text"].(string); txt != "" {
							if roleLow == "user" {
								lastUser = txt
							}
							if transcript.Len() < 64*1024 {
								transcript.WriteString(role)
								transcript.WriteString(": ")
								transcript.WriteString(txt)
								transcript.WriteByte('\n')
							}
						}
					}
				}
			} else if txt, ok := mm["content"].(string); ok && txt != "" {
				if roleLow == "user" {
					lastUser = txt
				}
				if transcript.Len() < 64*1024 {
					transcript.WriteString(role)
					transcript.WriteString(": ")
					transcript.WriteString(txt)
					transcript.WriteByte('\n')
				}
			}
			if i == len(msgs)-1 && roleLow == "tool" {
				h.SameTurn = true
			}
		}
		h.UserText = lastUser
		h.TranscriptText = transcript.String()
		lowUser := strings.ToLower(lastUser)
		if strings.Contains(lowUser, "compact") || strings.Contains(lowUser, "summarize our conversation") || strings.Contains(lowUser, "压缩对话") {
			h.Compact = true
		}
		h.TurnID = fmt.Sprintf("u%d", countUserMessages(msgs))
	}
	return h
}

func countUserMessages(msgs []any) int {
	n := 0
	for _, m := range msgs {
		if mm, ok := m.(map[string]any); ok {
			if strings.EqualFold(fmt.Sprint(mm["role"]), "user") {
				n++
			}
		}
	}
	return n
}

func buildCandidateSources(snap *aigw.RuntimeSnapshot) []rgruntime.CandidateSource {
	if snap == nil {
		return nil
	}
	var out []rgruntime.CandidateSource
	for poolName, pool := range snap.Pools {
		if pool == nil {
			continue
		}
		for _, t := range pool.Targets {
			if !t.Enabled {
				continue
			}
			info, ok := snap.ProviderClusters[t.Cluster]
			if !ok {
				continue
			}
			w := float64(t.Weight)
			if w <= 0 {
				w = 1
			}
			if len(t.Models) == 0 {
				out = append(out, rgruntime.CandidateSource{
					Pool:              poolName,
					Target:            t.Name,
					Cluster:           t.Cluster,
					Provider:          info.Provider,
					BaseURL:           info.BaseURL,
					APIStyle:          info.APIStyle,
					CredentialSecret:  t.CredentialSecret,
					Model:             "*",
					UpstreamModel:     "*",
					SupportsStreaming: info.SupportsStreaming,
					Weight:            w,
				})
				continue
			}
			for _, mm := range t.Models {
				out = append(out, rgruntime.CandidateSource{
					Pool:              poolName,
					Target:            t.Name,
					Cluster:           t.Cluster,
					Provider:          info.Provider,
					BaseURL:           info.BaseURL,
					APIStyle:          info.APIStyle,
					CredentialSecret:  t.CredentialSecret,
					Model:             mm.RequestedModel,
					UpstreamModel:     mm.UpstreamModel,
					SupportsStreaming: info.SupportsStreaming,
					Weight:            w,
				})
			}
		}
	}
	return out
}

func resolveSessionKey(req *voyhttp.Request, prefixHash uint64) string {
	if req != nil && req.Headers != nil {
		for _, hdr := range []string{"X-Session-Id", "X-Conversation-Id", "X-Thread-Id", "X-Client-Session"} {
			if v := strings.TrimSpace(req.Headers.Get(hdr)); v != "" {
				return v
			}
		}
	}
	if prefixHash != 0 {
		return fmt.Sprintf("pfx-%x", prefixHash)
	}
	return ""
}

type preparedRouteGroup struct {
	group       *routegroup.Group
	matchSource string
	allGroups   map[string]*routegroup.Group
	sources     []rgruntime.CandidateSource
	teamID      string
	vkID        string
}

// prepareRouteGroup extracts immutable RouteGroup metadata inside SnapshotStore's
// short RLock so PlanGroupFor (which may call an external Advisor) runs lock-free.
func (f *filter) prepareRouteGroup(snap *aigw.RuntimeSnapshot, requestedModel string) *preparedRouteGroup {
	if snap == nil || len(snap.RouteGroups) == 0 {
		return nil
	}
	var teamID, vkID string
	if f.identity != nil {
		teamID = f.identity.TeamID
		vkID = f.identity.VirtualKeyID
	}
	g, matchSource := routegroup.LookupGroup(snap.RouteGroups, teamID, requestedModel)
	if g == nil {
		return nil
	}
	allGroups := make(map[string]*routegroup.Group, len(snap.RouteGroups))
	for k, v := range snap.RouteGroups {
		allGroups[k] = v
	}
	return &preparedRouteGroup{
		group:       g,
		matchSource: matchSource,
		allGroups:   allGroups,
		sources:     buildCandidateSources(snap),
		teamID:      teamID,
		vkID:        vkID,
	}
}

func (f *filter) executeRouteGroupPlan(
	ctx *voyhttp.StreamContext,
	prep *preparedRouteGroup,
	requestedModel string,
	streamRequested bool,
	prefixHash uint64,
) (plan []aigw.AttemptCandidate, rgCtx *aigw.RouteGroupContext, statusCode int, errMsg, errCode string) {
	g := prep.group
	if !g.AllowsKey(prep.vkID) {
		return nil, nil, 403, fmt.Sprintf("virtual key is not authorized for route group %q", g.ID), "route_group_forbidden"
	}

	eng := f.deps.RouteEngine
	if eng == nil {
		eng = rgruntime.NewEngine(rgruntime.Options{})
	}

	hints := extractBodyHints(ctx.Request.Body)
	agent := ""
	folder := ""
	if ctx.Request != nil && ctx.Request.Headers != nil {
		agent = ctx.Request.Headers.Get("X-Agent-Name")
		if agent == "" {
			agent = ctx.Request.Headers.Get("User-Agent")
		}
		folder = ctx.Request.Headers.Get("X-Working-Dir")
		if folder == "" {
			folder = ctx.Request.Headers.Get("X-Workspace-Dir")
		}
	}
	estPrompt := aigw.EstimateRequestTokens(ctx.Request.Body, aigw.EstimationCharsDiv4, 0)
	sessionKey := resolveSessionKey(ctx.Request, prefixHash)

	planReq := rgruntime.PlanRequest{
		Group:        g,
		AllGroups:    prep.allGroups,
		Sources:      prep.sources,
		SessionKey:   sessionKey,
		RequestBytes: int64(len(ctx.Request.Body)),
		Match: routegroup.MatchInput{
			Now:          time.Now().UTC(),
			Agent:        agent,
			Folder:       folder,
			PromptTokens: estPrompt,
			HasImage:     hints.HasImage,
			HasTools:     hints.HasTools,
			Compact:      hints.Compact,
			UserText:     hints.UserText,
		},
		Signal: rgruntime.TurnSignal{
			SameTurn: hints.SameTurn,
		},
	}

	outcome := eng.PlanGroupFor(ctx.RequestContext(), planReq)
	if outcome.StrictError != "" {
		return nil, nil, 409, outcome.StrictError, "strict_affinity_broken"
	}

	var attempts []aigw.AttemptCandidate
	for _, c := range outcome.Candidates {
		if streamRequested && !c.SupportsStreaming {
			continue
		}
		attempts = append(attempts, aigw.AttemptCandidate{
			Pool:              c.Pool,
			Target:            c.Target,
			Cluster:           c.Cluster,
			Provider:          c.Provider,
			BaseURL:           c.BaseURL,
			APIStyle:          c.APIStyle,
			CredentialSecret:  c.CredentialID,
			UpstreamModel:     c.UpstreamModel,
			SupportsStreaming: c.SupportsStreaming,
		})
	}
	if len(attempts) == 0 {
		return nil, nil, 503, fmt.Sprintf("no eligible upstream candidate in route group %q", g.ID), "no_upstream"
	}

	trace := routegroup.RouteTrace{
		TraceID:        aigw.NewUUIDv4(),
		RequestUUID:    f.requestUUID,
		NodeID:         f.deps.NodeID,
		TeamID:         prep.teamID,
		VirtualKeyID:   prep.vkID,
		GroupID:        g.ID,
		MatchSource:    prep.matchSource,
		RequestedModel: requestedModel,
		Strategy:       outcome.Strategy,
		OccurredAt:     planReq.Match.Now,
		Agent:          agent,
		Folder:         folder,
		PromptTokens:   estPrompt,
		HasImage:       hints.HasImage,
		HasTools:       hints.HasTools,
		Compact:        hints.Compact,
		Streamed:       streamRequested,
		Rule:           outcome.RuleTrace,
		Affinity:       outcome.AffinityTrace,
		Order:          outcome.Weighed,
	}

	rgCtx = &aigw.RouteGroupContext{
		Engine:          eng,
		Group:           g,
		AllGroups:       prep.allGroups,
		Sources:         prep.sources,
		PlanReq:         planReq,
		Outcome:         outcome,
		Trace:           trace,
		SessionKey:      sessionKey,
		TurnID:          hints.TurnID,
		PoolName:        "group/" + g.ID,
		ToolResultCount: hints.ToolResultCount,
		StepCount:       hints.StepCount,
		TranscriptText:  hints.TranscriptText,
	}
	return attempts, rgCtx, 0, "", ""
}

func (f *filter) finalizeRouteGroup() string {
	if f.aiCtx == nil || f.aiCtx.RouteGroup == nil {
		return ""
	}
	rg := f.aiCtx.RouteGroup
	eng := rg.Engine

	rg.Trace.FinalStatus = f.responseCode
	rg.Trace.FinalError = f.failureReason
	rg.Trace.Success = f.responseCode >= 200 && f.responseCode < 300

	if rg.SelectedCandidate != nil {
		sel := rg.SelectedCandidate
		rg.Trace.SelectedMember = sel.Member
		rg.Trace.SelectedModel = sel.UpstreamModel

		if eng != nil {
			if rg.Trace.Success {
				// Record speed metrics (TTFT + TPS)
				var ttftMs, tps float64
				if rg.StreamScanner != nil && rg.StreamScanner.HasFirstContent() {
					ttftMs = rg.StreamScanner.TTFTMs()
					tps = rg.StreamScanner.EstimateTPS(f.aiCtx.Usage.CompletionTokens)
				} else if !f.aiCtx.FirstTokenAt.IsZero() && !f.startedAt.IsZero() {
					ttftMs = float64(f.aiCtx.FirstTokenAt.Sub(f.startedAt).Microseconds()) / 1000.0
					if !f.aiCtx.LastTokenAt.IsZero() && f.aiCtx.LastTokenAt.After(f.aiCtx.FirstTokenAt) && f.aiCtx.Usage.CompletionTokens > 1 {
						durSec := f.aiCtx.LastTokenAt.Sub(f.aiCtx.FirstTokenAt).Seconds()
						if durSec > 0.05 {
							tps = float64(f.aiCtx.Usage.CompletionTokens) / durSec
						}
					}
				} else if f.ttfb > 0 {
					ttftMs = float64(f.ttfb.Microseconds()) / 1000.0
				}
				if ttftMs > 0 {
					eng.Speeds.Record(sel.SeatKey, ttftMs, tps, rg.PlanReq.RequestBytes, 0)
				}
				if f.aiCtx.Usage.TotalTokens > 0 {
					eng.RecordTokens(sel.SeatKey, f.aiCtx.Usage.TotalTokens)
				}
				// Update session affinity & cache warmth
				eng.Affinity.Stick(
					rg.Group.ID,
					rg.SessionKey,
					sel.SeatKey,
					sel.Member,
					sel.Provider,
					sel.UpstreamModel,
					f.aiCtx.Usage.CachedInputTokens,
					f.aiCtx.Usage.CacheCreationTokens,
					0,
				)
			} else if len(rg.Trace.Tries) > 0 {
				lastTry := rg.Trace.Tries[len(rg.Trace.Tries)-1]
				if lastTry.FailureKind == string(rgruntime.FailQuota) || lastTry.FailureKind == string(rgruntime.FailCredit) {
					routes.Drained(rg.PoolName, sel.SeatKey)
				}
			}
		}
	}

	if eng != nil && eng.Traces != nil {
		rg.Trace = eng.Traces.Push(rg.Trace)
	}
	raw, err := json.Marshal(rg.Trace)
	if err != nil {
		return ""
	}
	f.aiCtx.RouteTraceJSON = string(raw)
	return f.aiCtx.RouteTraceJSON
}
