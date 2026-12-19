package http

import "testing"

func TestDynamicPipelineThreeLevelMergeAndOverride(t *testing.T) {
	p := NewDynamicPipeline(nil)
	err := p.Sync([]PluginSpec{
		{
			Name:     "global-hdr",
			Plugin:   "header_mutation",
			Scope:    ScopeGlobal,
			Priority: 10,
			Config:   map[string]any{"add_request_headers": map[string]string{"x-global": "1"}},
		},
		{
			Name:     "domain-hdr",
			Plugin:   "header_mutation",
			Scope:    ScopeDomain,
			Targets:  []string{"*.example.com"},
			Priority: 20,
			Config:   map[string]any{"add_request_headers": map[string]string{"x-domain": "yes"}},
		},
		{
			Name:     "global-hdr",
			Plugin:   "header_mutation",
			Scope:    ScopeRoute,
			Targets:  []string{"health-route"},
			Disabled: true,
		},
		{
			Name:    "block-bad-ip",
			Plugin:  "ip_restriction",
			Scope:   ScopeRoute,
			Targets: []string{"chat-route"},
			Config:  map[string]any{"deny": []any{"1.2.3.4"}},
		},
	})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}

	// 1. Domain + Route match: global-hdr + domain-hdr + block-bad-ip
	facs := p.ResolveFactories("api.example.com", "chat-route", nil)
	if len(facs) != 3 {
		t.Fatalf("expected 3 filters for api.example.com/chat-route, got %d", len(facs))
	}
	chain := NewFilterChain(facs)
	hdrs := HeaderMap{}
	hdrs.Set("x-forwarded-for", "1.2.3.4")
	ctx := &StreamContext{
		Request: &Request{Headers: hdrs},
	}
	filters := chain.NewFilters()
	RunDecode(ctx, filters)
	if ctx.Response == nil || ctx.Response.StatusCode != 403 {
		t.Fatalf("expected 403 from ip_restriction, got resp=%+v", ctx.Response)
	}
	if hdrs.Get("x-global") != "1" || hdrs.Get("x-domain") != "yes" {
		t.Fatalf("expected global & domain headers mutated, got %+v", hdrs)
	}

	// 2. Route override disables global-hdr on health-route, domain does not match other.org
	facsHealth := p.ResolveFactories("other.org", "health-route", nil)
	if len(facsHealth) != 0 {
		t.Fatalf("expected 0 filters when global disabled on route and domain unmatched, got %d", len(facsHealth))
	}
}
