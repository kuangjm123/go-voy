package aigwfilter

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"go-voy/pkg/aigw"
	"go-voy/pkg/config"
	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/policy"
)

// boundRateLimit associates a resolved RateLimitPolicy with its mounting entity layer.
type boundRateLimit struct {
	layer       policy.Layer
	subject     string
	modelBucket string
	pol         *aigw.RateLimitPolicy
}

// boundQuota associates a resolved QuotaPolicy with its mounting entity layer.
type boundQuota struct {
	layer    policy.Layer
	stableID string
	pol      *aigw.QuotaPolicy
}

type collectedPolicies struct {
	team        *aigw.Team
	member      *aigw.TeamMember
	stage1GCRA  []boundRateLimit // VK and Route QPM
	stage2Conc  []boundRateLimit // VK, Member, Team, Route Concurrency
	stage2TPM   []boundRateLimit // Entity x ModelMatch TPM
	stage2Quota []boundQuota     // Team, Member Quota
}

func (f *filter) resolveMemberStableID(tm *aigw.TeamMember) string {
	if tm != nil {
		return tm.StableSubjectID()
	}
	if f.identity != nil {
		if f.identity.StableMemberID != "" {
			return f.identity.StableMemberID
		}
		if f.identity.TeamID != "" && f.identity.MemberID != "" {
			return f.identity.TeamID + "/" + f.identity.MemberID
		}
	}
	return "default"
}

// collectAllPolicies gathers all bound policies across Team, TeamMember,
// VirtualKey, and Route from the immutable snapshot. Returns a non-empty
// missingName when fail-closed snapshot integrity is violated (missing
// TeamConfig or missing referenced policy).
func (f *filter) collectAllPolicies(snap *aigw.RuntimeSnapshot, aiRoute *config.AIRouteConfig, canonicalModel string) (*collectedPolicies, string, *aigw.AuthError) {
	cp := &collectedPolicies{}
	if snap == nil {
		return cp, "snapshot", nil
	}

	var teamID string
	if f.identity != nil {
		teamID = f.identity.TeamID
	} else if f.vk != nil {
		teamID = f.vk.TeamID
	}

	// 1. Resolve TeamConfig (fail-closed if Teams table is populated or TeamConfig required).
	if teamID != "" {
		if snap.Teams != nil && snap.Teams.Len() > 0 {
			team, ok := snap.Teams.Get(teamID)
			if !ok || team == nil {
				return nil, "team/" + teamID, nil
			}
			if team.Status == aigw.StatusDisabled {
				return nil, "", &aigw.AuthError{
					StatusCode: 403,
					Reason:     "team_disabled",
					Message:    fmt.Sprintf("team %s is disabled", teamID),
					Code:       "team_disabled",
				}
			}
			cp.team = team
		} else if f.deps.RequireTeamConfig {
			return nil, "team/" + teamID, nil
		}
	}

	// 2. Resolve TeamMember
	if f.identity != nil && f.identity.TeamID != "" && f.identity.MemberID != "" && snap.TeamMembers != nil {
		if tm, ok := snap.TeamMembers.Get("tm/" + f.identity.TeamID + "/" + f.identity.MemberID); ok && tm != nil {
			cp.member = tm
		}
	}

	if f.deps.Policy == nil {
		return cp, "", nil
	}

	addRL := func(layer policy.Layer, subject, polName string) string {
		if polName == "" {
			return ""
		}
		pol, ok := snap.RateLimits.Get(polName)
		if !ok || pol == nil {
			return polName
		}
		modelBucket, matched := pol.ModelMatch.MatchBucket(canonicalModel)
		if !matched {
			return ""
		}
		br := boundRateLimit{
			layer:       layer,
			subject:     subject,
			modelBucket: modelBucket,
			pol:         pol,
		}
		if pol.QPM != nil {
			cp.stage1GCRA = append(cp.stage1GCRA, br)
		}
		if pol.Concurrency != nil {
			cp.stage2Conc = append(cp.stage2Conc, br)
		}
		if pol.TPM != nil {
			cp.stage2TPM = append(cp.stage2TPM, br)
		}
		return ""
	}

	addQuota := func(layer policy.Layer, stableID, polName string) string {
		if polName == "" {
			return ""
		}
		pol, ok := snap.Quotas.Get(polName)
		if !ok || pol == nil {
			return polName
		}
		cp.stage2Quota = append(cp.stage2Quota, boundQuota{
			layer:    layer,
			stableID: stableID,
			pol:      pol,
		})
		return ""
	}

	// A. Team policies
	if cp.team != nil {
		for _, name := range cp.team.RateLimitPolicies {
			if miss := addRL(policy.LayerTeam, cp.team.TeamID, name); miss != "" {
				return nil, miss, nil
			}
		}
		for _, name := range cp.team.QuotaPolicies {
			if miss := addQuota(policy.LayerTeam, cp.team.TeamID, name); miss != "" {
				return nil, miss, nil
			}
		}
	}

	// B. TeamMember policies
	if cp.member != nil {
		memberSubj := f.resolveMemberStableID(cp.member)
		for _, name := range cp.member.RateLimitPolicies {
			if miss := addRL(policy.LayerMember, memberSubj, name); miss != "" {
				return nil, miss, nil
			}
		}
		for _, name := range cp.member.QuotaPolicies {
			if miss := addQuota(policy.LayerMember, memberSubj, name); miss != "" {
				return nil, miss, nil
			}
		}
	}

	// C. VirtualKey policies
	if f.vk != nil {
		for _, name := range f.vk.RateLimitPolicies {
			if miss := addRL(policy.LayerKey, f.vk.KeyID, name); miss != "" {
				return nil, miss, nil
			}
		}
		if f.vk.LifetimeBudgetMicros > 0 {
			curr := aigw.DefaultBaseCurrency
			if f.pricingResolver != nil && f.pricingResolver.BaseCurrency() != "" {
				curr = f.pricingResolver.BaseCurrency()
			}
			cp.stage2Quota = append(cp.stage2Quota, boundQuota{
				layer:    policy.LayerKey,
				stableID: f.vk.KeyID,
				pol: &aigw.QuotaPolicy{
					Name:            "vk-lifetime/" + f.vk.KeyID,
					Period:          aigw.PeriodLifetime,
					Timezone:        "UTC",
					Unit:            aigw.UnitMicros,
					Currency:        curr,
					HardLimit:       f.vk.LifetimeBudgetMicros,
					MaxReservation:  0, // truncated reservation clamps to remaining lifetime balance
					FailureMode:     aigw.FailClosed,
					EnforcementMode: aigw.EnforcementEnforce,
				},
			})
		}
	}

	// D. Route policies
	if aiRoute != nil {
		routeName := ""
		if f.route != nil {
			routeName = f.route.Name
		}
		if routeName == "" {
			routeName = "default"
		}
		for _, name := range aiRoute.RateLimitPolicies {
			if miss := addRL(policy.LayerRoute, routeName, name); miss != "" {
				return nil, miss, nil
			}
		}
	}

	return cp, "", nil
}

// runStage1GCRA executes VK and Route GCRA QPM checks BEFORE cache lookup to
// protect semantic cache Embedder. Returns false if the request was rejected.
func (f *filter) runStage1GCRA(ctx *voyhttp.StreamContext, cp *collectedPolicies) bool {
	if f.deps.Policy == nil || cp == nil || len(cp.stage1GCRA) == 0 {
		return true
	}
	reqCtx := ctx.RequestContext()
	for _, item := range cp.stage1GCRA {
		res, err := f.deps.Policy.CheckGCRA(reqCtx, policy.GCRACheckRequest{
			Layer:       item.layer,
			Subject:     item.subject,
			ModelBucket: item.modelBucket,
			Policy:      item.pol,
		})
		if err != nil {
			f.rollbackRouteGCRA()
			f.sendAIError(ctx, 503, "policy backend unavailable", "server_error", "policy_backend_unavailable", nil)
			f.finalize()
			return false
		}
		if res.ShadowBreached {
			f.deps.Metrics.RecordShadowBreach(item.pol.Name)
		}
		if item.layer == policy.LayerKey && !item.pol.IsShadow() {
			f.vkGCRAResults = append(f.vkGCRAResults, res)
		}
		if !res.Allowed {
			f.rollbackRouteGCRA()
			f.deps.Metrics.RecordRateLimitedLayer(string(item.layer))
			hdrs := mergeHeaders(retryAfterHeader(res.RetryAfter), f.vkRateLimitHeaders())
			f.sendAIError(ctx, 429, "QPM rate limit exceeded", "rate_limit_error", "rate_limit_exceeded", hdrs)
			f.finalize()
			return false
		}
		// Only record Route GCRA buckets for rollback (VK buckets are NEVER rolled back).
		if item.layer == policy.LayerRoute && !item.pol.IsShadow() {
			f.routeGCRAResults = append(f.routeGCRAResults, res)
		}
	}
	return true
}

func (f *filter) rollbackRouteGCRA() {
	if f.deps.Policy == nil || len(f.routeGCRAResults) == 0 {
		return
	}
	rbCtx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	for _, res := range f.routeGCRAResults {
		_ = f.deps.Policy.RollbackGCRA(rbCtx, res)
	}
	f.routeGCRAResults = nil
}

// buildStage2Request merges all Concurrency, TPM, and Quota policies into unique
// subject buckets/ledgers so each bucket is written ONCE and checked against N
// thresholds in a single Redis Pipeline RTT.
func (f *filter) buildStage2Request(
	cp *collectedPolicies,
	resID string,
	concTTL time.Duration,
	estTokens int64,
	estMicros int64,
	skipMicrosQuota bool,
	estimateFor func(aigw.TokenEstimationStrategy) int64,
	now time.Time,
) policy.Stage2Request {
	var req policy.Stage2Request

	type rlKey struct {
		layer       policy.Layer
		subject     string
		modelBucket string
	}
	concMap := make(map[rlKey]int)
	for _, item := range cp.stage2Conc {
		k := rlKey{item.layer, item.subject, item.modelBucket}
		idx, ok := concMap[k]
		if !ok {
			idx = len(req.Concurrency)
			concMap[k] = idx
			req.Concurrency = append(req.Concurrency, policy.ConcurrencyBucketRequest{
				Layer:       item.layer,
				Subject:     item.subject,
				ModelBucket: item.modelBucket,
				TTL:         concTTL,
			})
		}
		req.Concurrency[idx].Policies = append(req.Concurrency[idx].Policies, item.pol)
	}

	tpmMap := make(map[rlKey]int)
	for _, item := range cp.stage2TPM {
		k := rlKey{item.layer, item.subject, item.modelBucket}
		est := estimateFor(item.pol.Estimation)
		idx, ok := tpmMap[k]
		if !ok {
			idx = len(req.TPM)
			tpmMap[k] = idx
			req.TPM = append(req.TPM, policy.TPMBucketRequest{
				Layer:         item.layer,
				Subject:       item.subject,
				ModelBucket:   item.modelBucket,
				ReservationID: fmt.Sprintf("%s:tpm:%d", resID, idx),
				Estimated:     est,
			})
		} else if est > req.TPM[idx].Estimated {
			req.TPM[idx].Estimated = est
		}
		req.TPM[idx].Policies = append(req.TPM[idx].Policies, item.pol)
	}

	type qKey struct {
		layer    policy.Layer
		stableID string
		unit     aigw.QuotaUnit
		currency string
		period   aigw.QuotaPeriod
		tz       string
	}
	qMap := make(map[qKey]int)
	for _, item := range cp.stage2Quota {
		if item.pol.Unit == aigw.UnitMicros && skipMicrosQuota {
			continue
		}
		tz := item.pol.Timezone
		if tz == "" {
			tz = "UTC"
		}
		curr := policy.QuotaCurrencySegment(item.pol.Unit, item.pol.Currency)
		k := qKey{item.layer, item.stableID, item.pol.Unit, curr, item.pol.Period, tz}
		estAmt := estTokens
		if item.pol.Unit == aigw.UnitMicros {
			estAmt = estMicros
		}
		idx, ok := qMap[k]
		if !ok {
			idx = len(req.Quotas)
			qMap[k] = idx
			req.Quotas = append(req.Quotas, policy.QuotaLedgerRequest{
				Layer:         item.layer,
				StableID:      item.stableID,
				ReservationID: fmt.Sprintf("%s:q:%d", resID, idx),
				Unit:          item.pol.Unit,
				Currency:      item.pol.Currency,
				Period:        item.pol.Period,
				Timezone:      tz,
				Estimated:     estAmt,
				Now:           now,
			})
		}
		req.Quotas[idx].Policies = append(req.Quotas[idx].Policies, item.pol)
	}

	return req
}

func (f *filter) computeConcurrencyTTL() time.Duration {
	const minTTL = 60 * time.Second
	var routeTimeout time.Duration
	if f.route != nil {
		routeTimeout = f.route.Timeout.Std()
	}
	if routeTimeout > 0 {
		candidate := routeTimeout + 15*time.Second
		if candidate > minTTL {
			return candidate
		}
	}
	return minTTL
}

// maybeRenewConcurrency asynchronously renews held concurrency leases during
// long-lived SSE streams once elapsed time since acquisition/last renewal >= TTL/2.
func (f *filter) maybeRenewConcurrency() {
	if f.deps.Policy == nil || len(f.concLeases) == 0 || f.concTTL <= 0 || f.finalized.Load() {
		return
	}
	halfTTL := f.concTTL / 2
	if halfTTL < time.Second {
		halfTTL = time.Second
	}
	if time.Since(f.lastConcRenew) < halfTTL {
		return
	}
	if !f.renewInFlight.CompareAndSwap(false, true) {
		return
	}
	f.lastConcRenew = time.Now()
	leasesCopy := append([]*policy.ConcurrencyLease(nil), f.concLeases...)
	go func() {
		defer f.renewInFlight.Store(false)
		if f.finalized.Load() {
			return
		}
		rCtx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		for _, lease := range leasesCopy {
			if f.finalized.Load() {
				return
			}
			_ = f.deps.Policy.RenewConcurrency(rCtx, lease)
		}
	}()
}

// vkRateLimitHeaders returns VirtualKey-level x-ratelimit-* headers only
// (never leaking Team quota or Route shared bucket balances).
func (f *filter) vkRateLimitHeaders() voyhttp.HeaderMap {
	if len(f.vkGCRAResults) == 0 {
		return nil
	}
	tight := f.vkGCRAResults[0]
	for _, r := range f.vkGCRAResults[1:] {
		if r.Remaining < tight.Remaining || (r.Remaining == tight.Remaining && r.Limit < tight.Limit) {
			tight = r
		}
	}
	resetSecs := int(tight.ResetAfter.Seconds())
	if resetSecs < 0 {
		resetSecs = 0
	}
	h := make(voyhttp.HeaderMap)
	h.Set("X-RateLimit-Limit-Requests", strconv.FormatUint(tight.Limit, 10))
	h.Set("X-RateLimit-Remaining-Requests", strconv.FormatInt(tight.Remaining, 10))
	h.Set("X-RateLimit-Reset-Requests", strconv.Itoa(resetSecs)+"s")
	return h
}

func mergeHeaders(maps ...voyhttp.HeaderMap) voyhttp.HeaderMap {
	var out voyhttp.HeaderMap
	for _, m := range maps {
		for k, vals := range m {
			if out == nil {
				out = make(voyhttp.HeaderMap)
			}
			for _, v := range vals {
				out.Set(k, v)
			}
		}
	}
	return out
}

func applyVKRateLimitHeaders(dst voyhttp.HeaderMap, src voyhttp.HeaderMap) {
	if dst == nil || len(src) == 0 {
		return
	}
	for k, vals := range src {
		if len(vals) > 0 {
			dst.Set(k, vals[0])
		}
	}
}

// resolveEffectivePriority computes request TrafficPriority from Team and VK
// priority_override, guaranteeing VK never elevates above its Team's priority.
func resolveEffectivePriority(team *aigw.Team, vk *aigw.VirtualKey) aigw.TrafficPriority {
	p := aigw.PriorityP1Normal
	if team != nil && team.Priority != 0 {
		p = team.Priority
	}
	if vk != nil && vk.PriorityOverride != 0 {
		if vk.PriorityOverride >= p {
			p = vk.PriorityOverride
		}
	}
	return p
}
