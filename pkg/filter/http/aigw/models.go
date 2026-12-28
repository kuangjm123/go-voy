package aigwfilter

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	nethttp "net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"go-voy/pkg/aigw"
	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/routegroup"
	"go-voy/pkg/router"
)

const (
	listWaitHeader    = "X-Models-Wait"
	listWaitHeaderAlt = "List-Wait"
	listWaitMaxSec    = 50
	listSettleDelay   = 200 * time.Millisecond
	ollamaVersion     = "0.12.6"
)

type modelEndpointKind int

const (
	modelEndpointNone modelEndpointKind = iota
	modelEndpointList                   // GET /v1/models, GET /models, GET /teams/<t>/v1/models
	modelEndpointGet                    // GET /v1/models/{id...}, GET /models/{id...}, GET /teams/<t>/v1/models/{id...}
	modelEndpointGeminiList             // GET /v1beta/models
	modelEndpointOllamaTags             // GET /api/tags
	modelEndpointOllamaShow             // POST /api/show
	modelEndpointOllamaVersion          // GET /api/version
)

type parsedModelRoute struct {
	kind    modelEndpointKind
	modelID string
	query   url.Values
}

// parseModelEndpoint classifies a request into one of the supported model
// discovery endpoints while properly stripping query parameters and supporting
// model IDs that contain slashes (e.g. /v1/models/openai/gpt-5.4).
func parseModelEndpoint(method, rawPath string) parsedModelRoute {
	pathPart := rawPath
	var query url.Values
	if u, err := url.ParseRequestURI(rawPath); err == nil {
		pathPart = u.Path
		query = u.Query()
	} else if idx := strings.IndexByte(rawPath, '?'); idx >= 0 {
		pathPart = rawPath[:idx]
		query, _ = url.ParseQuery(rawPath[idx+1:])
	}
	clean := strings.TrimRight(pathPart, "/")
	if clean == "" {
		clean = "/"
	}

	if strings.EqualFold(method, nethttp.MethodPost) {
		if clean == "/api/show" {
			return parsedModelRoute{kind: modelEndpointOllamaShow, query: query}
		}
		return parsedModelRoute{}
	}

	if !strings.EqualFold(method, nethttp.MethodGet) {
		return parsedModelRoute{}
	}

	switch {
	case clean == "/v1beta/models":
		return parsedModelRoute{kind: modelEndpointGeminiList, query: query}
	case clean == "/api/tags":
		return parsedModelRoute{kind: modelEndpointOllamaTags, query: query}
	case clean == "/api/version":
		return parsedModelRoute{kind: modelEndpointOllamaVersion, query: query}
	case clean == "/models" || clean == "/v1/models" || strings.HasSuffix(clean, "/v1/models"):
		return parsedModelRoute{kind: modelEndpointList, query: query}
	case strings.HasPrefix(clean, "/models/"):
		id := decodeModelID(strings.TrimPrefix(clean, "/models/"))
		if id != "" {
			return parsedModelRoute{kind: modelEndpointGet, modelID: id, query: query}
		}
	case strings.HasPrefix(clean, "/v1/models/"):
		id := decodeModelID(strings.TrimPrefix(clean, "/v1/models/"))
		if id != "" {
			return parsedModelRoute{kind: modelEndpointGet, modelID: id, query: query}
		}
	default:
		if idx := strings.Index(clean, "/v1/models/"); idx > 0 {
			id := decodeModelID(clean[idx+len("/v1/models/"):])
			if id != "" {
				return parsedModelRoute{kind: modelEndpointGet, modelID: id, query: query}
			}
		}
	}
	return parsedModelRoute{}
}

func decodeModelID(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if unesc, err := url.PathUnescape(raw); err == nil && strings.TrimSpace(unesc) != "" {
		return strings.TrimSpace(unesc)
	}
	return raw
}

// isRootLevelModelEndpoint reports whether the path is a root-level model
// endpoint that should fall back to the default /v1 AI route when ai_routes
// only defines prefix "/v1".
func isRootLevelModelEndpoint(kind modelEndpointKind, rawPath string) bool {
	if kind == modelEndpointNone {
		return false
	}
	pathPart := rawPath
	if idx := strings.IndexByte(rawPath, '?'); idx >= 0 {
		pathPart = rawPath[:idx]
	}
	return strings.HasPrefix(pathPart, "/models") ||
		strings.HasPrefix(pathPart, "/v1beta/models") ||
		strings.HasPrefix(pathPart, "/api/")
}

// matchDefaultV1Route resolves the default /v1 AI route for root-level model
// discovery endpoints without exposing team-isolated /teams/<id>/v1 routes.
func matchDefaultV1Route(prov *router.Provider, orig *voyhttp.Request) *router.Route {
	if prov == nil || orig == nil {
		return nil
	}
	synth := *orig
	synth.Path = "/v1/models"
	return prov.Match(&synth)
}

type catalogModel struct {
	ID              string
	OwnedBy         string
	Kind            string // "chat" | "image" | "video"
	Reasoning       bool
	Vision          bool
	ContextWindow   int
	MaxOutputTokens int
	NativeEndpoints []string
}

// buildCatalogFor collects visible models for the matched route & snapshot,
// applying VirtualKey allowed_models filtering and enriching each model with
// provider ownership, capability flags, and native endpoint hints.
func (f *filter) buildCatalogFor(route *router.Route, snap *aigw.RuntimeSnapshot) []catalogModel {
	if route == nil || route.AI == nil {
		return nil
	}

	byID := make(map[string]*catalogModel)
	poolNames := make(map[string]struct{})

	addModel := func(rawID, poolName string) {
		id := strings.TrimSpace(rawID)
		if id == "" || id == "*" {
			return
		}
		if f.vk != nil && aigw.CheckModelPermission(f.vk, id) != nil {
			return
		}
		owner, endpoints := resolvePoolMetadata(snap, poolName)
		if existing, ok := byID[id]; ok {
			if existing.OwnedBy == "aigw" && owner != "" {
				existing.OwnedBy = owner
			}
			for _, ep := range endpoints {
				if !slices.Contains(existing.NativeEndpoints, ep) {
					existing.NativeEndpoints = append(existing.NativeEndpoints, ep)
				}
			}
			return
		}
		if owner == "" {
			owner = "aigw"
		}
		if len(endpoints) == 0 {
			endpoints = []string{"/v1/chat/completions"}
		}
		cm := &catalogModel{
			ID:              id,
			OwnedBy:         owner,
			Kind:            classifyModelKind(id),
			Reasoning:       inferReasoning(id),
			Vision:          inferVision(id),
			ContextWindow:   inferContextWindow(id),
			MaxOutputTokens: inferMaxOutputTokens(id),
			NativeEndpoints: endpoints,
		}
		byID[id] = cm
	}

	if route.AI.ProviderPool != "" {
		poolNames[route.AI.ProviderPool] = struct{}{}
	}
	for _, mr := range route.AI.ModelRoutes {
		pn := mr.ProviderPool
		if pn == "" {
			pn = route.AI.ProviderPool
		}
		if pn != "" {
			poolNames[pn] = struct{}{}
		}
		addModel(mr.Model, pn)
	}
	if snap != nil {
		for pn := range poolNames {
			pool, ok := snap.Pools.Get(pn)
			if !ok || pool == nil {
				continue
			}
			for _, t := range pool.Targets {
				for _, mm := range t.Models {
					addModel(mm.RequestedModel, pn)
				}
			}
		}

		// Expose visible RouteGroups and honor Group.Unlists (hiding underlying members).
		var teamID, vkID string
		if f.identity != nil {
			teamID = f.identity.TeamID
			vkID = f.identity.VirtualKeyID
		}
		unlisted := make(map[string]struct{})
		snap.RouteGroups.Range(func(_ string, g *routegroup.Group) bool {
			if g == nil || g.Disabled {
				return true
			}
			if g.TeamID != "" && g.TeamID != teamID {
				return true
			}
			if !g.AllowsKey(vkID) {
				return true
			}
			exposed := g.ExposedModelID()
			if exposed != "" && (f.vk == nil || aigw.CheckModelPermission(f.vk, exposed) == nil) {
				ctxWin := g.Context
				if ctxWin <= 0 {
					ctxWin = 200000
				}
				maxOut := g.Output
				if maxOut <= 0 {
					maxOut = 16384
				}
				byID[exposed] = &catalogModel{
					ID:              exposed,
					OwnedBy:         "route-group",
					Kind:            "chat",
					Reasoning:       g.Effort != "" || len(g.Levels) > 0,
					Vision:          true,
					ContextWindow:   ctxWin,
					MaxOutputTokens: maxOut,
					NativeEndpoints: []string{"/v1/chat/completions", "/v1/messages", "/v1/responses"},
				}
			}
			if g.Unlists {
				for _, m := range g.Members {
					ref := routegroup.ParseMemberRef(m)
					if !ref.IsGroup && ref.Model != "" {
						unlisted[strings.ToLower(ref.Model)] = struct{}{}
					}
				}
			}
			return true
		})
		for id := range byID {
			if _, hide := unlisted[strings.ToLower(id)]; hide && byID[id].OwnedBy != "route-group" {
				delete(byID, id)
			}
		}
	}

	ids := make([]string, 0, len(byID))
	for id := range byID {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	out := make([]catalogModel, 0, len(ids))
	for _, id := range ids {
		out = append(out, *byID[id])
	}
	return out
}

func resolvePoolMetadata(snap *aigw.RuntimeSnapshot, poolName string) (owner string, endpoints []string) {
	if snap == nil || poolName == "" {
		return "", nil
	}
	pool, ok := snap.Pools.Get(poolName)
	if !ok || pool == nil {
		return "", nil
	}
	for _, t := range pool.Targets {
		info, ok := snap.ProviderClusters.Get(t.Cluster)
		if !ok {
			continue
		}
		if owner == "" && strings.TrimSpace(info.Provider) != "" {
			owner = strings.TrimSpace(info.Provider)
		}
		for _, ep := range nativeEndpointsForStyle(info.APIStyle) {
			if !slices.Contains(endpoints, ep) {
				endpoints = append(endpoints, ep)
			}
		}
	}
	return owner, endpoints
}

func nativeEndpointsForStyle(style string) []string {
	switch strings.ToUpper(strings.TrimSpace(style)) {
	case "API_STYLE_OPENAI_RESPONSES":
		return []string{"/v1/responses", "/v1/chat/completions"}
	case "API_STYLE_ANTHROPIC_MESSAGES":
		return []string{"/v1/messages"}
	case "API_STYLE_GEMINI":
		return []string{"/v1beta/models"}
	case "API_STYLE_OLLAMA":
		return []string{"/api/chat"}
	default:
		return []string{"/v1/chat/completions"}
	}
}

func classifyModelKind(id string) string {
	lo := strings.ToLower(id)
	for _, kw := range []string{"sora", "veo-", "veo/", "cogvideo", "kling", "wanx", "video"} {
		if strings.Contains(lo, kw) {
			return "video"
		}
	}
	for _, kw := range []string{"dall-e", "gpt-image", "imagen", "midjourney", "stable-diffusion", "sdxl", "flux-", "flux.", "kolors", "recraft"} {
		if strings.Contains(lo, kw) {
			return "image"
		}
	}
	return "chat"
}

func inferReasoning(id string) bool {
	lo := strings.ToLower(id)
	for _, kw := range []string{"reasoner", "-r1", "deepseek-r1", "deepseek-v4", "o1", "o3", "o4", "thinking", "qwq", "gpt-5"} {
		if strings.Contains(lo, kw) {
			return true
		}
	}
	return false
}

func inferVision(id string) bool {
	lo := strings.ToLower(id)
	for _, kw := range []string{"gpt-4o", "gpt-4.1", "gpt-5", "claude-3", "claude-4", "claude-sonnet", "claude-opus", "gemini-", "vl", "vision"} {
		if strings.Contains(lo, kw) {
			return true
		}
	}
	return false
}

func inferContextWindow(id string) int {
	lo := strings.ToLower(id)
	switch {
	case strings.Contains(lo, "gemini-2") || strings.Contains(lo, "gemini-1.5"):
		return 1048576
	case strings.Contains(lo, "gpt-5") || strings.Contains(lo, "gpt-4.1"):
		return 400000
	case strings.Contains(lo, "claude-"):
		return 200000
	case strings.Contains(lo, "deepseek-") || strings.Contains(lo, "gpt-4o") || strings.Contains(lo, "o3") || strings.Contains(lo, "o4"):
		return 128000
	default:
		return 0
	}
}

func inferMaxOutputTokens(id string) int {
	lo := strings.ToLower(id)
	switch {
	case strings.Contains(lo, "gpt-5"):
		return 128000
	case strings.Contains(lo, "claude-"):
		return 64000
	case strings.Contains(lo, "deepseek-reasoner") || strings.Contains(lo, "deepseek-v4"):
		return 64000
	case strings.Contains(lo, "deepseek-") || strings.Contains(lo, "gpt-4o"):
		return 16384
	default:
		return 0
	}
}

func parseRequestedKinds(query url.Values, userAgent string, formatText bool) (map[string]bool, error) {
	rawVals := query["kind"]
	if len(rawVals) == 0 {
		// Cherry Studio categorizes image/video models client-side; return all kinds by default.
		if !formatText && strings.Contains(userAgent, "CherryStudio/") {
			return map[string]bool{"chat": true, "image": true, "video": true}, nil
		}
		return map[string]bool{"chat": true}, nil
	}
	kinds := make(map[string]bool)
	for _, raw := range rawVals {
		for _, part := range strings.Split(raw, ",") {
			k := strings.ToLower(strings.TrimSpace(part))
			if k == "" {
				continue
			}
			switch k {
			case "all":
				kinds["chat"] = true
				kinds["image"] = true
				kinds["video"] = true
			case "chat", "image", "video":
				kinds[k] = true
			default:
				return nil, fmt.Errorf("unsupported kind %q (expected chat, image, video, or all)", k)
			}
		}
	}
	if len(kinds) == 0 {
		kinds["chat"] = true
	}
	return kinds, nil
}

func buildModelObject(m catalogModel) map[string]any {
	obj := map[string]any{
		"id":           m.ID,
		"object":       "model",
		"type":         "model",
		"created":      0,
		"created_at":   "2025-01-01T00:00:00Z",
		"owned_by":     m.OwnedBy,
		"display_name": m.ID,
	}

	if m.Kind != "chat" {
		obj["kind"] = m.Kind
		if m.Kind == "image" {
			obj["supported_endpoint_types"] = []string{"image-generation", "image-edit"}
		} else if m.Kind == "video" {
			obj["supported_endpoint_types"] = []string{"openai-video"}
		}
		return obj
	}

	params := []string{"tools", "tool_choice"}
	if m.Reasoning {
		obj["reasoning"] = true
		obj["supported_reasoning_levels"] = []map[string]string{
			{"effort": "low"},
			{"effort": "medium"},
			{"effort": "high"},
		}
		obj["reasoning_levels"] = []string{"low", "medium", "high"}
		params = append(params, "reasoning")
	}
	obj["tool_call"] = true
	obj["supported_parameters"] = params

	inputs := []string{"text"}
	if m.Vision {
		inputs = append(inputs, "image")
	}
	obj["modalities"] = map[string][]string{
		"input":  inputs,
		"output": {"text"},
	}

	if m.ContextWindow > 0 {
		obj["context_window"] = m.ContextWindow
		obj["context_length"] = m.ContextWindow
		obj["max_input_tokens"] = m.ContextWindow
	}
	if m.MaxOutputTokens > 0 {
		outTok := m.MaxOutputTokens
		if m.ContextWindow > 0 && outTok > m.ContextWindow {
			outTok = m.ContextWindow
		}
		obj["max_output_tokens"] = outTok
	}
	if len(m.NativeEndpoints) > 0 {
		obj["native_endpoints"] = m.NativeEndpoints
	}
	return obj
}

// computeListETag produces a strong ETag `"ml-<24hex>"` from status + body.
func computeListETag(status int, body []byte) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%d\n", status)
	h.Write(body)
	return `"ml-` + hex.EncodeToString(h.Sum(nil)[:12]) + `"`
}

// ifNoneMatchMatches implements RFC 9110 weak ETag comparison (stripping W/
// prefixes so reverse proxies rewriting strong tags to weak tags still match).
func ifNoneMatchMatches(headerVal, etag string) bool {
	headerVal = strings.TrimSpace(headerVal)
	if headerVal == "" || etag == "" {
		return false
	}
	if headerVal == "*" {
		return true
	}
	want := stripWeakPrefix(etag)
	for _, part := range strings.Split(headerVal, ",") {
		if stripWeakPrefix(part) == want {
			return true
		}
	}
	return false
}

func stripWeakPrefix(tag string) string {
	tag = strings.TrimSpace(tag)
	if strings.HasPrefix(tag, "W/") || strings.HasPrefix(tag, "w/") {
		tag = strings.TrimSpace(tag[2:])
	}
	return tag
}

func parseWaitSeconds(hdrs voyhttp.HeaderMap) (int, bool) {
	if hdrs == nil {
		return 0, false
	}
	raw := strings.TrimSpace(hdrs.Get(listWaitHeader))
	if raw == "" {
		raw = strings.TrimSpace(hdrs.Get(listWaitHeaderAlt))
	}
	if raw == "" {
		return 0, false
	}
	secs, err := strconv.Atoi(raw)
	if err != nil || secs <= 0 {
		return 0, false
	}
	if secs > listWaitMaxSec {
		secs = listWaitMaxSec
	}
	return secs, true
}

func (f *filter) renderModelsListPayload(route *router.Route, snap *aigw.RuntimeSnapshot, kinds map[string]bool, formatText bool) (contentType string, body []byte) {
	catalog := f.buildCatalogFor(route, snap)
	filtered := make([]catalogModel, 0, len(catalog))
	for _, m := range catalog {
		if kinds[m.Kind] {
			filtered = append(filtered, m)
		}
	}

	if formatText {
		var b strings.Builder
		for _, m := range filtered {
			b.WriteString(m.ID)
			b.WriteByte('\n')
		}
		return "text/plain; charset=utf-8", []byte(b.String())
	}

	data := make([]map[string]any, 0, len(filtered))
	for _, m := range filtered {
		data = append(data, buildModelObject(m))
	}
	resp := map[string]any{
		"object":   "list",
		"has_more": false,
		"data":     data,
	}
	if len(filtered) > 0 {
		resp["first_id"] = filtered[0].ID
		resp["last_id"] = filtered[len(filtered)-1].ID
	}
	body, _ = json.Marshal(resp)
	return "application/json", body
}

// handleModelEndpoint dispatches GET /v1/models, GET /models, GET /v1/models/{id...},
// GET /v1beta/models, GET /api/tags, and GET /api/version.
func (f *filter) handleModelEndpoint(ctx *voyhttp.StreamContext, parsed parsedModelRoute) {
	switch parsed.kind {
	case modelEndpointList:
		f.handleListModels(ctx, parsed.query)
	case modelEndpointGet:
		f.handleGetModel(ctx, parsed.modelID)
	case modelEndpointGeminiList:
		f.handleGeminiListModels(ctx)
	case modelEndpointOllamaTags:
		f.handleOllamaTags(ctx)
	case modelEndpointOllamaVersion:
		f.handleOllamaVersion(ctx)
	}
}

func (f *filter) handleListModels(ctx *voyhttp.StreamContext, query url.Values) {
	formatText := strings.EqualFold(strings.TrimSpace(query.Get("format")), "text")
	userAgent := ""
	ifNoneMatch := ""
	if ctx.Request != nil && ctx.Request.Headers != nil {
		userAgent = ctx.Request.Headers.Get("User-Agent")
		ifNoneMatch = ctx.Request.Headers.Get("If-None-Match")
	}

	kinds, err := parseRequestedKinds(query, userAgent, formatText)
	if err != nil {
		f.sendAIError(ctx, nethttp.StatusBadRequest, err.Error(), "invalid_request_error", "invalid_kind", nil)
		return
	}

	// Event-driven long-polling when List-Wait / X-Models-Wait header is supplied.
	if waitSec, wantWait := parseWaitSeconds(ctx.Request.Headers); wantWait && ifNoneMatch != "" {
		f.handleListModelsLongPoll(ctx, kinds, formatText, ifNoneMatch, waitSec)
		return
	}

	var snap *aigw.RuntimeSnapshot
	if b := f.currentBundle(ctx); b != nil {
		snap = b.AIGW
	}
	ct, body := f.renderModelsListPayload(f.route, snap, kinds, formatText)
	etag := computeListETag(nethttp.StatusOK, body)
	extra := make(voyhttp.HeaderMap)
	extra.Set("ETag", etag)
	extra.Set("Cache-Control", "private, no-cache")
	if ifNoneMatchMatches(ifNoneMatch, etag) {
		f.responseCode = nethttp.StatusNotModified
		ctx.SendLocalReplyWithHeaders(nethttp.StatusNotModified, "", nil, extra)
		if ctx.StreamInfo != nil {
			ctx.StreamInfo.ResponseCode = nethttp.StatusNotModified
		}
		return
	}

	f.responseCode = nethttp.StatusOK
	ctx.SendLocalReplyWithHeaders(nethttp.StatusOK, ct, body, extra)
	if ctx.StreamInfo != nil {
		ctx.StreamInfo.ResponseCode = nethttp.StatusOK
	}
}

func (f *filter) handleListModelsLongPoll(ctx *voyhttp.StreamContext, kinds map[string]bool, formatText bool, ifNoneMatch string, waitSec int) {
	deadline := time.NewTimer(time.Duration(waitSec) * time.Second)
	defer deadline.Stop()
	reqCtx := ctx.RequestContext()
	waitStr := strconv.Itoa(waitSec)

	// Long-poll waits for fresh updates, so drop the entry snapshot and read
	// fresh coherent bundles per wakeup.
	ctx.ReleaseConfigSnapshot()

	for {
		// Subscribe BEFORE reading state so no concurrent publish is missed.
		bundleCh := f.deps.Bundles.Changed()
		b := f.deps.Bundles.Load()
		prov := f.resolveProvider(b)
		var curSnap *aigw.RuntimeSnapshot
		if b != nil {
			curSnap = b.AIGW
		}

		curRoute := f.route
		if prov != nil && ctx.Request != nil {
			if m := prov.Match(ctx.Request); m != nil && m.AI != nil {
				curRoute = m
			} else if m := matchDefaultV1Route(prov, ctx.Request); m != nil && m.AI != nil {
				curRoute = m
			}
		}

		ct, body := f.renderModelsListPayload(curRoute, curSnap, kinds, formatText)
		etag := computeListETag(nethttp.StatusOK, body)
		if !ifNoneMatchMatches(ifNoneMatch, etag) {
			extra := make(voyhttp.HeaderMap)
			extra.Set("ETag", etag)
			extra.Set("Cache-Control", "no-store")
			extra.Set(listWaitHeader, waitStr)
			f.responseCode = nethttp.StatusOK
			ctx.SendLocalReplyWithHeaders(nethttp.StatusOK, ct, body, extra)
			if ctx.StreamInfo != nil {
				ctx.StreamInfo.ResponseCode = nethttp.StatusOK
			}
			return
		}

		select {
		case <-reqCtx.Done():
			f.responseCode = 499
			ctx.SendLocalReplyWithHeaders(499, "", nil, nil)
			return
		case <-deadline.C:
			extra := make(voyhttp.HeaderMap)
			extra.Set("ETag", etag)
			extra.Set("Cache-Control", "private, no-cache")
			extra.Set(listWaitHeader, waitStr)
			f.responseCode = nethttp.StatusNotModified
			ctx.SendLocalReplyWithHeaders(nethttp.StatusNotModified, "", nil, extra)
			if ctx.StreamInfo != nil {
				ctx.StreamInfo.ResponseCode = nethttp.StatusNotModified
			}
			return
		case <-bundleCh:
		}

		// Coalesce burst writes with a short 200ms settle debounce.
		settle := time.NewTimer(listSettleDelay)
		select {
		case <-reqCtx.Done():
			settle.Stop()
			return
		case <-deadline.C:
			settle.Stop()
		case <-settle.C:
		}
	}
}

// handleGetModel implements GET /v1/models/{id...} and GET /models/{id...}.
func (f *filter) handleGetModel(ctx *voyhttp.StreamContext, requestedID string) {
	var snap *aigw.RuntimeSnapshot
	if b := f.currentBundle(ctx); b != nil {
		snap = b.AIGW
	}
	catalog := f.buildCatalogFor(f.route, snap)
	var matched *catalogModel
	for i := range catalog {
		if catalog[i].ID == requestedID {
			matched = &catalog[i]
			break
		}
	}
	// Fallback: match bare model ID when caller omits or includes a provider/ prefix.
	if matched == nil {
		bareReq := bareModelID(requestedID)
		for i := range catalog {
			if bareModelID(catalog[i].ID) == bareReq {
				matched = &catalog[i]
				break
			}
		}
	}
	if matched == nil {
		f.sendAIError(ctx, nethttp.StatusNotFound, fmt.Sprintf("unknown model %q", requestedID), "invalid_request_error", "model_not_found", nil)
		return
	}
	body, _ := json.Marshal(buildModelObject(*matched))
	extra := voyhttp.HeaderMap{
		"Cache-Control": []string{"private, no-cache"},
	}
	f.responseCode = nethttp.StatusOK
	ctx.SendLocalReplyWithHeaders(nethttp.StatusOK, "application/json", body, extra)
	if ctx.StreamInfo != nil {
		ctx.StreamInfo.ResponseCode = nethttp.StatusOK
	}
}

func bareModelID(id string) string {
	if idx := strings.LastIndexByte(id, '/'); idx >= 0 && idx < len(id)-1 {
		return id[idx+1:]
	}
	return id
}

// handleGeminiListModels implements GET /v1beta/models.
func (f *filter) handleGeminiListModels(ctx *voyhttp.StreamContext) {
	var snap *aigw.RuntimeSnapshot
	if b := f.currentBundle(ctx); b != nil {
		snap = b.AIGW
	}
	catalog := f.buildCatalogFor(f.route, snap)
	type geminiEntry struct {
		Name                       string   `json:"name"`
		DisplayName                string   `json:"displayName"`
		Description                string   `json:"description"`
		SupportedGenerationMethods []string `json:"supportedGenerationMethods"`
	}
	entries := make([]geminiEntry, 0, len(catalog))
	for _, m := range catalog {
		if m.Kind != "chat" {
			continue
		}
		entries = append(entries, geminiEntry{
			Name:                       "models/" + m.ID,
			DisplayName:                m.ID,
			Description:                m.ID + " via aigw",
			SupportedGenerationMethods: []string{"generateContent", "streamGenerateContent", "countTokens"},
		})
	}
	body, _ := json.Marshal(map[string]any{"models": entries})
	extra := voyhttp.HeaderMap{"Cache-Control": []string{"private, no-cache"}}
	f.responseCode = nethttp.StatusOK
	ctx.SendLocalReplyWithHeaders(nethttp.StatusOK, "application/json", body, extra)
	if ctx.StreamInfo != nil {
		ctx.StreamInfo.ResponseCode = nethttp.StatusOK
	}
}

// handleOllamaTags implements GET /api/tags.
func (f *filter) handleOllamaTags(ctx *voyhttp.StreamContext) {
	var snap *aigw.RuntimeSnapshot
	if b := f.currentBundle(ctx); b != nil {
		snap = b.AIGW
	}
	catalog := f.buildCatalogFor(f.route, snap)
	type ollamaModel struct {
		Name         string         `json:"name"`
		Model        string         `json:"model"`
		ModifiedAt   string         `json:"modified_at"`
		Size         int64          `json:"size"`
		Digest       string         `json:"digest"`
		Details      map[string]any `json:"details"`
		Capabilities []string       `json:"capabilities"`
	}
	out := make([]ollamaModel, 0, len(catalog))
	for _, m := range catalog {
		if m.Kind != "chat" {
			continue
		}
		sum := sha256.Sum256([]byte(m.ID))
		caps := ollamaCapabilities(m)
		out = append(out, ollamaModel{
			Name:       m.ID,
			Model:      m.ID,
			ModifiedAt: "2025-01-01T00:00:00Z",
			Size:       0,
			Digest:     hex.EncodeToString(sum[:]),
			Details: map[string]any{
				"parent_model":       "",
				"format":             "api",
				"family":             m.OwnedBy,
				"families":           []string{m.OwnedBy},
				"parameter_size":     "unknown",
				"quantization_level": "unknown",
			},
			Capabilities: caps,
		})
	}
	body, _ := json.Marshal(map[string]any{"models": out})
	extra := voyhttp.HeaderMap{"Cache-Control": []string{"private, no-cache"}}
	f.responseCode = nethttp.StatusOK
	ctx.SendLocalReplyWithHeaders(nethttp.StatusOK, "application/json", body, extra)
	if ctx.StreamInfo != nil {
		ctx.StreamInfo.ResponseCode = nethttp.StatusOK
	}
}

// handleOllamaVersion implements GET /api/version.
func (f *filter) handleOllamaVersion(ctx *voyhttp.StreamContext) {
	body, _ := json.Marshal(map[string]string{"version": ollamaVersion})
	f.responseCode = nethttp.StatusOK
	ctx.SendLocalReplyWithHeaders(nethttp.StatusOK, "application/json", body, nil)
	if ctx.StreamInfo != nil {
		ctx.StreamInfo.ResponseCode = nethttp.StatusOK
	}
}

// handleOllamaShow implements POST /api/show (called from DecodeData once the
// JSON body has arrived).
func (f *filter) handleOllamaShow(ctx *voyhttp.StreamContext) {
	var req struct {
		Model string `json:"model"`
		Name  string `json:"name"`
	}
	if ctx.Request != nil && len(ctx.Request.Body) > 0 {
		_ = json.Unmarshal(ctx.Request.Body, &req)
	}
	target := strings.TrimSpace(req.Model)
	if target == "" {
		target = strings.TrimSpace(req.Name)
	}
	target = strings.TrimSuffix(target, ":latest")
	if target == "" {
		f.sendAIError(ctx, nethttp.StatusBadRequest, "model is required", "invalid_request_error", "invalid_request", nil)
		return
	}

	var snap *aigw.RuntimeSnapshot
	if b := f.currentBundle(ctx); b != nil {
		snap = b.AIGW
	}
	catalog := f.buildCatalogFor(f.route, snap)
	var matched *catalogModel
	for i := range catalog {
		if catalog[i].ID == target || bareModelID(catalog[i].ID) == bareModelID(target) {
			matched = &catalog[i]
			break
		}
	}
	if matched == nil {
		f.sendAIError(ctx, nethttp.StatusNotFound, fmt.Sprintf("model %q not found", target), "invalid_request_error", "model_not_found", nil)
		return
	}

	ctxLen := matched.ContextWindow
	if ctxLen <= 0 {
		ctxLen = 128000 // safe fallback so Ollama clients don't truncate to 0
	}
	arch := matched.OwnedBy
	if arch == "" {
		arch = "aigw"
	}
	resp := map[string]any{
		"details": map[string]any{
			"parent_model":       "",
			"format":             "api",
			"family":             arch,
			"families":           []string{arch},
			"parameter_size":     "unknown",
			"quantization_level": "unknown",
		},
		"model_info": map[string]any{
			"general.architecture":    arch,
			arch + ".context_length":  ctxLen,
			"general.context_length":  ctxLen,
		},
		"capabilities": ollamaCapabilities(*matched),
	}
	body, _ := json.Marshal(resp)
	f.responseCode = nethttp.StatusOK
	ctx.SendLocalReplyWithHeaders(nethttp.StatusOK, "application/json", body, nil)
	if ctx.StreamInfo != nil {
		ctx.StreamInfo.ResponseCode = nethttp.StatusOK
	}
}

func ollamaCapabilities(m catalogModel) []string {
	caps := []string{"completion", "tools"}
	if m.Vision {
		caps = append(caps, "vision")
	}
	if m.Reasoning {
		caps = append(caps, "thinking")
	}
	return caps
}
