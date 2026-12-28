package router

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	nethttp "net/http"
	"os"
	"strings"
	"time"

	"go-voy/pkg/aigw"
	"go-voy/pkg/aigw/codec"
	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/routegroup"
	rgruntime "go-voy/pkg/routegroup/runtime"
	"go-voy/pkg/routes"
	"go-voy/pkg/upstream"
)

// forwardRouteGroup executes the complete L3 RouteGroup runtime loop:
//   - Two-level concurrency lanes (member cap -> account cap, WaitFull vs laneMate overflow)
//   - Streaming FirstToken timeout failover (last candidate retries once then passes through)
//   - Semantic failure classification (RestOnFailure + Sink on 429 + PoisonDetector anti-avalanche + ProbeOne)
//   - Full-failure Patience replan loop (exponential backoff + Retry-After + budget up to 240s)
//   - Advisor Gate final answer Review (APPROVE / REDO / FAIL_OPEN)
func (f *filter) forwardRouteGroup(ctx *voyhttp.StreamContext, aiCtx *aigw.RequestContext) {
	rg := aiCtx.RouteGroup
	eng := rg.Engine
	g := rg.Group

	timeout := f.route.Timeout.Std()
	if aiCtx.FallbackPolicy != nil && aiCtx.FallbackPolicy.TotalTimeout > 0 {
		timeout = aiCtx.FallbackPolicy.TotalTimeout
	}
	patienceBudget := g.Waits()
	if patienceBudget > timeout {
		timeout = patienceBudget + 30*time.Second
	}
	if timeout <= 0 {
		timeout = 90 * time.Second
	}

	reqCtx := ctx.RequestContext()
	baseCtx, cancel := context.WithTimeout(reqCtx, timeout)
	handoff := false
	defer func() {
		if !handoff {
			cancel()
		}
	}()

	var perTry time.Duration
	if aiCtx.FallbackPolicy != nil {
		perTry = aiCtx.FallbackPolicy.PerTryTimeout
	}
	firstTokDur := time.Duration(g.FirstToken) * time.Second

	start := time.Now()
	patienceDeadline := start.Add(patienceBudget)
	f.stats.upstreamRqTotal.Inc()

	var (
		lastErr      error
		lastResp     *nethttp.Response
		lastBody     []byte
		lastHost     *upstream.Host
		lastCluster  *upstream.Cluster
		lastLatency  time.Duration
		lastAPIStyle string
	)
	totalAttempts := 0
	candidates := rg.Outcome.Candidates

	// Pre-resolve candidate clusters from the per-request immutable config
	// snapshot and release the snapshot before entering long-lived retries/SSE.
	candClusters := make(map[string]*upstream.Cluster, len(rg.Sources)+len(candidates))
	for _, src := range rg.Sources {
		if _, ok := candClusters[src.Cluster]; !ok {
			candClusters[src.Cluster] = f.resolveCluster(ctx, src.Cluster)
		}
	}
	for _, pc := range candidates {
		if _, ok := candClusters[pc.Cluster]; !ok {
			candClusters[pc.Cluster] = f.resolveCluster(ctx, pc.Cluster)
		}
	}
	ctx.ReleaseConfigSnapshot()

	for round := 0; round <= rgruntime.MaxPatienceRounds; round++ {
		if round > 0 {
			// Replan on Patience retry round
			rg.PlanReq.Match.Now = time.Now().UTC()
			reOutcome := eng.PlanGroupFor(baseCtx, rg.PlanReq)
			if len(reOutcome.Candidates) > 0 {
				candidates = reOutcome.Candidates
			}
		}

		var poison rgruntime.PoisonDetector
		hadBusyFailure := false
		var earliestRetryAfter time.Duration
		triedIdx := make(map[int]bool, len(candidates))
		probedResting := false

		// Limit to single locked seat if AffinityStrict (unless FailSafety happens).
		maxCands := len(candidates)
		if rg.Outcome.StrictLocked && maxCands > 1 {
			maxCands = 1
		}

		for i := 0; i < maxCands; i++ {
			if baseCtx.Err() != nil {
				lastErr = baseCtx.Err()
				break
			}
			if triedIdx[i] {
				continue
			}

			// ProbeOne protection: if we reached resting candidates after ready ones failed,
			// only probe the single earliest-recovering resting seat instead of hammering all.
			if candidates[i].Bucket == "resting" || candidates[i].Bucket == "lack_resting" {
				if probedResting {
					continue
				}
				probeIdx := rgruntime.ProbeOneIndex(candidates[i:maxCands])
				if probeIdx < 0 {
					continue
				}
				i += probeIdx
				probedResting = true
			}

			// Acquire two-level concurrency lane (member cap -> account cap).
			chosenIdx, lease, overflowed, laneErr := eng.Lanes.AcquireOrOverflow(baseCtx, g.ID, candidates[:maxCands], i, g.WaitFull)
			if laneErr != nil {
				lastErr = laneErr
				break
			}
			triedIdx[chosenIdx] = true
			pc := candidates[chosenIdx]
			isLastCand := chosenIdx == maxCands-1

			attemptCand := aigw.AttemptCandidate{
				Pool:              pc.Pool,
				Target:            pc.Target,
				Cluster:           pc.Cluster,
				Provider:          pc.Provider,
				BaseURL:           pc.BaseURL,
				APIStyle:          pc.APIStyle,
				CredentialSecret:  pc.CredentialID,
				UpstreamModel:     pc.UpstreamModel,
				SupportsStreaming: pc.SupportsStreaming,
			}

			totalAttempts++
			if totalAttempts > 1 {
				f.stats.upstreamRqRetry.Inc()
			}

			cluster := candClusters[pc.Cluster]
			if cluster == nil {
				lease.Release()
				lastErr = fmt.Errorf("no cluster %s", pc.Cluster)
				rg.Trace.Tries = append(rg.Trace.Tries, routegroup.TryRecord{
					Attempt:        totalAttempts,
					Round:          round,
					Member:         pc.Member,
					Provider:       pc.Provider,
					Model:          pc.UpstreamModel,
					CredentialID:   pc.CredentialID,
					FailureKind:    string(rgruntime.FailUnreached),
					Error:          "cluster_unavailable",
					LaneOverflowed: overflowed,
				})
				continue
			}

			attemptStart := time.Now()
			var (
				host           *upstream.Host
				resp           *nethttp.Response
				body           []byte
				latency        time.Duration
				err            error
				releaseCluster func()
			)

			if aiCtx.StreamRequested {
				host, resp, releaseCluster, latency, err = f.runOneAIAttemptStream(baseCtx, perTry, cluster, attemptCand, aiCtx, totalAttempts)
				if err == nil && resp.StatusCode >= 200 && resp.StatusCode < 300 && isSSEContentType(resp.Header.Get("Content-Type")) {
					// Apply FirstToken streaming guard before committing bytes to downstream client.
					streamBody := resp.Body
					var scanner *rgruntime.FirstTokenScanner
					if firstTokDur > 0 {
						guardedBody, sc, ftErr := rgruntime.WaitForFirstToken(baseCtx, resp.Body, firstTokDur, attemptStart)
						if ftErr != nil && errors.Is(ftErr, rgruntime.ErrFirstTokenTimeout) {
							releaseCluster()
							if isLastCand {
								// Last candidate: reconnect once then pass through without resting.
								host, resp, releaseCluster, latency, err = f.runOneAIAttemptStream(baseCtx, perTry, cluster, attemptCand, aiCtx, totalAttempts)
								if err == nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
									streamBody = resp.Body
								}
							} else {
								lease.Release()
								hadBusyFailure = true
								rg.Trace.Tries = append(rg.Trace.Tries, routegroup.TryRecord{
									Attempt:        totalAttempts,
									Round:          round,
									Member:         pc.Member,
									Provider:       pc.Provider,
									Model:          pc.UpstreamModel,
									CredentialID:   pc.CredentialID,
									LatencyMs:      time.Since(attemptStart).Milliseconds(),
									FailureKind:    "first_token_timeout",
									Error:          ftErr.Error(),
									LaneOverflowed: overflowed,
								})
								continue
							}
						} else if ftErr == nil {
							streamBody = guardedBody
							scanner = sc
						} else {
							releaseCluster()
							err = ftErr
						}
					}

					if err == nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
						eng.Rests.RecordSuccess(pc.Provider, pc.CredentialID, pc.UpstreamModel)
						selCopy := pc
						rg.SelectedCandidate = &selCopy
						rg.StreamScanner = scanner
						var ttftMs int64
						if scanner != nil && scanner.HasFirstContent() {
							ttftMs = int64(scanner.TTFTMs())
						}
						rg.Trace.Tries = append(rg.Trace.Tries, routegroup.TryRecord{
							Attempt:        totalAttempts,
							Round:          round,
							Member:         pc.Member,
							Provider:       pc.Provider,
							Model:          pc.UpstreamModel,
							CredentialID:   pc.CredentialID,
							StatusCode:     resp.StatusCode,
							LatencyMs:      latency.Milliseconds(),
							TTFTMs:         ttftMs,
							LaneOverflowed: overflowed,
						})
						aiCtx.Attempts = append(aiCtx.Attempts, aigw.AttemptRecord{
							Attempt:      totalAttempts,
							Provider:     pc.Provider,
							Cluster:      pc.Cluster,
							Pool:         pc.Pool,
							Target:       pc.Target,
							CredentialID: pc.CredentialID,
							StatusCode:   resp.StatusCode,
							Latency:      latency,
							Billable:     true,
						})
						aiCtx.Executor.RecordAttemptResult(pc.Provider, resp.StatusCode, nil)
						wrapped := &handoffReadCloser{
							inner: streamBody,
							release: func() {
								releaseCluster()
								lease.Release()
							},
							cancel: cancel,
							onClose: func() {
								f.stats.upstreamRqTime.Observe(float64(time.Since(start).Microseconds()) / 1000.0)
							},
						}
						aiCtx.UpstreamProtocol = codec.ParseProtocol(pc.APIStyle)
						handoff = true
						f.setStreamResponse(ctx, resp, wrapped, host, cluster, totalAttempts, latency)
						return
					}
				}
				if err == nil && resp != nil {
					body, err = io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
					_ = resp.Body.Close()
					releaseCluster()
				}
			} else {
				host, resp, body, latency, err = f.runOneAIAttempt(baseCtx, perTry, cluster, attemptCand, aiCtx, totalAttempts)
			}

			// Non-streaming or failed attempt: release concurrency lane now.
			lease.Release()

			if err == nil && resp != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
				// Advisor Gate final-answer review (non-streaming, final non-tool-call reply).
				verdict := rgruntime.VerdictSkipped
				if strings.TrimSpace(g.Review) != "" && !strings.EqualFold(g.Review, pc.Member) && !responseHasToolCalls(body) {
					dec := eng.Reviewer.Review(baseCtx, rgruntime.ReviewRequest{
						GroupID:        g.ID,
						SessionKey:     rg.SessionKey,
						TurnID:         rg.TurnID,
						ReviewerRef:    g.Review,
						ToolResultCnt:  rg.ToolResultCount,
						StepCount:      rg.StepCount,
						HasToolCalls:   false,
						TranscriptText: rg.TranscriptText,
						CandidateReply: extractReplyText(body),
					})
					verdict = dec.Verdict
					if verdict == rgruntime.VerdictRedo {
						rg.Trace.Tries = append(rg.Trace.Tries, routegroup.TryRecord{
							Attempt:        totalAttempts,
							Round:          round,
							Member:         pc.Member,
							Provider:       pc.Provider,
							Model:          pc.UpstreamModel,
							CredentialID:   pc.CredentialID,
							StatusCode:     resp.StatusCode,
							LatencyMs:      latency.Milliseconds(),
							FailureKind:    "review_redo",
							ReviewVerdict:  string(verdict),
							LaneOverflowed: overflowed,
						})
						// Reroute directly to Reviewer member without resting original member!
						if revHost, revResp, revBody, revLat, revPC, revCluster, ok := f.runReviewerRedo(baseCtx, perTry, aiCtx, g.Review, totalAttempts+1); ok {
							totalAttempts++
							eng.Rests.RecordSuccess(revPC.Provider, revPC.CredentialID, revPC.UpstreamModel)
							rg.SelectedCandidate = revPC
							rg.Trace.Tries = append(rg.Trace.Tries, routegroup.TryRecord{
								Attempt:       totalAttempts,
								Round:         round,
								Member:        revPC.Member,
								Provider:      revPC.Provider,
								Model:         revPC.UpstreamModel,
								CredentialID:  revPC.CredentialID,
								StatusCode:    revResp.StatusCode,
								LatencyMs:     revLat.Milliseconds(),
								ReviewVerdict: "REDO_EXECUTED",
							})
							aiCtx.Attempts = append(aiCtx.Attempts, aigw.AttemptRecord{
								Attempt:      totalAttempts,
								Provider:     revPC.Provider,
								Cluster:      revPC.Cluster,
								Pool:         revPC.Pool,
								Target:       revPC.Target,
								CredentialID: revPC.CredentialID,
								StatusCode:   revResp.StatusCode,
								Latency:      revLat,
								Billable:     true,
							})
							aiCtx.UpstreamProtocol = codec.ParseProtocol(revPC.APIStyle)
							f.setResponse(ctx, revResp, revBody, revHost, revCluster, totalAttempts, revLat)
							f.stats.upstreamRqTime.Observe(float64(time.Since(start).Microseconds()) / 1000.0)
							return
						}
					}
				}

				eng.Rests.RecordSuccess(pc.Provider, pc.CredentialID, pc.UpstreamModel)
				selCopy := pc
				rg.SelectedCandidate = &selCopy
				rg.Trace.Tries = append(rg.Trace.Tries, routegroup.TryRecord{
					Attempt:        totalAttempts,
					Round:          round,
					Member:         pc.Member,
					Provider:       pc.Provider,
					Model:          pc.UpstreamModel,
					CredentialID:   pc.CredentialID,
					StatusCode:     resp.StatusCode,
					LatencyMs:      latency.Milliseconds(),
					ReviewVerdict:  string(verdict),
					LaneOverflowed: overflowed,
				})
				aiCtx.Attempts = append(aiCtx.Attempts, aigw.AttemptRecord{
					Attempt:      totalAttempts,
					Provider:     pc.Provider,
					Cluster:      pc.Cluster,
					Pool:         pc.Pool,
					Target:       pc.Target,
					CredentialID: pc.CredentialID,
					StatusCode:   resp.StatusCode,
					Latency:      latency,
					Billable:     true,
				})
				aiCtx.Executor.RecordAttemptResult(pc.Provider, resp.StatusCode, nil)
				aiCtx.UpstreamProtocol = codec.ParseProtocol(pc.APIStyle)
				f.setResponse(ctx, resp, body, host, cluster, totalAttempts, latency)
				f.stats.upstreamRqTime.Observe(float64(time.Since(start).Microseconds()) / 1000.0)
				return
			}

			// Handle failure: semantic classification + Rest + Sink + Anti-Avalanche PoisonDetector.
			statusCode := 0
			var ra time.Duration
			if resp != nil {
				statusCode = resp.StatusCode
				ra = rgruntime.ParseRetryAfter(resp.Header.Get("Retry-After"), time.Now())
				lastResp = resp
				lastBody = body
				lastHost = host
				lastCluster = cluster
				lastLatency = latency
				lastAPIStyle = pc.APIStyle
			}
			if err != nil {
				lastErr = err
			}

			kind := rgruntime.ClassifyFailure(statusCode, body, err)
			restKey, restEntry := eng.Rests.RestOnFailure(pc.Provider, pc.CredentialID, pc.UpstreamModel, kind, ra, fmt.Sprintf("http_%d", statusCode))
			sunk := false
			if kind == rgruntime.FailRate && g.SinkEnabled() {
				eng.Sinks.Sink(pc.SeatKey)
				sunk = true
			}
			if kind == rgruntime.FailQuota || kind == rgruntime.FailCredit {
				routes.Drained(rg.PoolName, pc.SeatKey)
			}

			restApplied := ""
			if restKey != "" {
				restApplied = fmt.Sprintf("%s until %s", kind, restEntry.Until.UTC().Format(time.RFC3339))
			}

			rg.Trace.Tries = append(rg.Trace.Tries, routegroup.TryRecord{
				Attempt:        totalAttempts,
				Round:          round,
				Member:         pc.Member,
				Provider:       pc.Provider,
				Model:          pc.UpstreamModel,
				CredentialID:   pc.CredentialID,
				StatusCode:     statusCode,
				LatencyMs:      latency.Milliseconds(),
				FailureKind:    string(kind),
				Error:          sanitizeAIError(err),
				RestApplied:    restApplied,
				SinkApplied:    sunk,
				LaneOverflowed: overflowed,
			})
			aiCtx.Attempts = append(aiCtx.Attempts, aigw.AttemptRecord{
				Attempt:      totalAttempts,
				Provider:     pc.Provider,
				Cluster:      pc.Cluster,
				Pool:         pc.Pool,
				Target:       pc.Target,
				CredentialID: pc.CredentialID,
				StatusCode:   statusCode,
				Latency:      latency,
				Error:        sanitizeAIError(err),
				Billable:     false,
			})
			aiCtx.Executor.RecordAttemptResult(pc.Provider, statusCode, err)

			// Content safety refusal breaks even AffinityStrict!
			if kind == rgruntime.FailSafety && rg.Outcome.StrictLocked && maxCands == 1 && len(candidates) > 1 {
				maxCands = len(candidates)
				continue
			}

			// Anti-avalanche poison detector: stop scanning and undo innocent account rests.
			if isPoison, undoKey := poison.Observe(pc.Provider, pc.SeatKey, restKey, statusCode, body, eng.Rests.ProviderRecentlyHealthy(pc.Provider, 10*time.Minute)); isPoison {
				eng.Rests.ClearKey(undoKey)
				eng.Rests.ClearKey(restKey)
				hadBusyFailure = false
				break
			}

			if rgruntime.IsBusyFailure(statusCode, kind) {
				hadBusyFailure = true
				if ra > 0 && (earliestRetryAfter == 0 || ra < earliestRetryAfter) {
					earliestRetryAfter = ra
				}
			}

			if errors.Is(reqCtx.Err(), context.Canceled) || errors.Is(err, context.Canceled) {
				hadBusyFailure = false
				break
			}
		}

		// Patience loop: if all candidates failed with transient busy errors and budget remains, sleep & replan!
		if !hadBusyFailure || baseCtx.Err() != nil || patienceBudget <= 0 {
			break
		}
		remaining := time.Until(patienceDeadline)
		delay, canWait := rgruntime.PatienceWaitDelay(round+1, earliestRetryAfter, remaining)
		if !canWait {
			break
		}
		rg.Trace.PatienceRounds++
		rg.Trace.PatienceWaitMs += delay.Milliseconds()
		if err := rgruntime.SleepWithHeartbeat(baseCtx, delay, nil); err != nil {
			lastErr = err
			break
		}
	}

	f.stats.upstreamRqTime.Observe(float64(time.Since(start).Microseconds()) / 1000.0)
	if lastResp != nil {
		if lastAPIStyle != "" {
			aiCtx.UpstreamProtocol = codec.ParseProtocol(lastAPIStyle)
		}
		f.setResponse(ctx, lastResp, lastBody, lastHost, lastCluster, totalAttempts, lastLatency)
		if lastResp.StatusCode >= 500 || lastResp.StatusCode == 429 {
			f.stats.upstreamRqError.Inc()
			if ctx.StreamInfo != nil {
				ctx.StreamInfo.FailureReason = fmt.Sprintf("upstream_%d", lastResp.StatusCode)
			}
		}
		return
	}

	f.stats.upstreamRqError.Inc()
	if ctx.StreamInfo != nil {
		ctx.StreamInfo.Attempts = totalAttempts
	}
	code := 502
	reason := "upstream connect error"
	if errors.Is(reqCtx.Err(), context.Canceled) || errors.Is(lastErr, context.Canceled) {
		code = 499
		reason = "downstream request canceled"
	} else if errors.Is(lastErr, context.DeadlineExceeded) || errors.Is(lastErr, os.ErrDeadlineExceeded) || errors.Is(baseCtx.Err(), context.DeadlineExceeded) {
		code = 504
		reason = "upstream request timeout"
	}
	f.localReply(ctx, code, reason)
}

func (f *filter) runReviewerRedo(
	baseCtx context.Context,
	perTry time.Duration,
	aiCtx *aigw.RequestContext,
	reviewerRef string,
	attempt int,
) (*upstream.Host, *nethttp.Response, []byte, time.Duration, *rgruntime.PlannedCandidate, *upstream.Cluster, bool) {
	rg := aiCtx.RouteGroup
	ref := routegroup.ParseMemberRef(reviewerRef)
	for _, src := range rg.Sources {
		if ref.Provider != "" && !strings.EqualFold(src.Provider, ref.Provider) {
			continue
		}
		if ref.Model != "" && !strings.EqualFold(src.Model, ref.Model) && !strings.EqualFold(src.UpstreamModel, ref.Model) && src.Model != "*" {
			continue
		}
		cluster := f.cm.Get(src.Cluster)
		if cluster == nil {
			continue
		}
		upModel := src.UpstreamModel
		if upModel == "" || upModel == "*" {
			upModel = ref.Model
		}
		cand := aigw.AttemptCandidate{
			Pool:              src.Pool,
			Target:            src.Target,
			Cluster:           src.Cluster,
			Provider:          src.Provider,
			BaseURL:           src.BaseURL,
			APIStyle:          src.APIStyle,
			CredentialSecret:  src.CredentialSecret,
			UpstreamModel:     upModel,
			SupportsStreaming: src.SupportsStreaming,
		}
		host, resp, body, lat, err := f.runOneAIAttempt(baseCtx, perTry, cluster, cand, aiCtx, attempt)
		if err == nil && resp != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
			pc := &rgruntime.PlannedCandidate{
				SeatKey:       fmt.Sprintf("%s/%s/%s", strings.ToLower(src.Provider), src.CredentialSecret, strings.ToLower(upModel)),
				Member:        reviewerRef,
				Pool:          src.Pool,
				Target:        src.Target,
				Cluster:       src.Cluster,
				Provider:      src.Provider,
				BaseURL:       src.BaseURL,
				APIStyle:      src.APIStyle,
				CredentialID:  src.CredentialSecret,
				Model:         src.Model,
				UpstreamModel: upModel,
			}
			return host, resp, body, lat, pc, cluster, true
		}
	}
	return nil, nil, nil, 0, nil, nil, false
}

func responseHasToolCalls(body []byte) bool {
	var raw map[string]any
	if json.Unmarshal(body, &raw) != nil {
		return false
	}
	if choices, ok := raw["choices"].([]any); ok && len(choices) > 0 {
		if c0, ok := choices[0].(map[string]any); ok {
			if msg, ok := c0["message"].(map[string]any); ok {
				if tc, ok := msg["tool_calls"].([]any); ok && len(tc) > 0 {
					return true
				}
			}
		}
	}
	if content, ok := raw["content"].([]any); ok {
		for _, b := range content {
			if bm, ok := b.(map[string]any); ok && strings.EqualFold(fmt.Sprint(bm["type"]), "tool_use") {
				return true
			}
		}
	}
	return false
}

func extractReplyText(body []byte) string {
	var raw map[string]any
	if json.Unmarshal(body, &raw) != nil {
		return string(body)
	}
	if choices, ok := raw["choices"].([]any); ok && len(choices) > 0 {
		if c0, ok := choices[0].(map[string]any); ok {
			if msg, ok := c0["message"].(map[string]any); ok {
				if txt, _ := msg["content"].(string); txt != "" {
					return txt
				}
			}
		}
	}
	if content, ok := raw["content"].([]any); ok {
		var sb strings.Builder
		for _, b := range content {
			if bm, ok := b.(map[string]any); ok {
				if txt, _ := bm["text"].(string); txt != "" {
					sb.WriteString(txt)
				}
			}
		}
		if sb.Len() > 0 {
			return sb.String()
		}
	}
	return string(body)
}
