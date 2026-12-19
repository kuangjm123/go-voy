package http

import (
	"fmt"
	"net"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

// FilterScope identifies where a dynamic HTTP filter is attached.
type FilterScope string

const (
	ScopeGlobal FilterScope = "GLOBAL"
	ScopeDomain FilterScope = "DOMAIN"
	ScopeRoute  FilterScope = "ROUTE"
)

// PluginSpec defines one dynamically configured HTTP filter / plugin rule
// (corresponding to WasmPlugin / ExtensionPlugin CRDs or xDS ECDS).
type PluginSpec struct {
	Name     string         `json:"name" yaml:"name"`
	Plugin   string         `json:"plugin" yaml:"plugin"` // registered plugin type
	Scope    FilterScope    `json:"scope" yaml:"scope"`
	Targets  []string       `json:"targets,omitempty" yaml:"targets,omitempty"` // domain names or route names
	Priority int            `json:"priority" yaml:"priority"`
	Disabled bool           `json:"disabled,omitempty" yaml:"disabled,omitempty"`
	Config   map[string]any `json:"config,omitempty" yaml:"config,omitempty"`
}

// PluginFactory instantiates a per-stream FilterFactory from plugin config.
// This extension point supports pure-Go plugins out of the box and allows
// external runtimes (e.g. ext_proc or optional Wasm) to be plugged in without
// coupling HCM to a specific runtime.
type PluginFactory func(cfg map[string]any) (FilterFactory, error)

// PluginRegistry maps plugin type names to their PluginFactory.
type PluginRegistry struct {
	mu        sync.RWMutex
	factories map[string]PluginFactory
}

// NewPluginRegistry creates a PluginRegistry with built-in pure-Go plugins.
func NewPluginRegistry() *PluginRegistry {
	r := &PluginRegistry{factories: make(map[string]PluginFactory)}
	r.Register("header_mutation", newHeaderMutationPlugin)
	r.Register("ip_restriction", newIPRestrictionPlugin)
	return r
}

// Register registers or replaces a named plugin factory.
func (r *PluginRegistry) Register(name string, fn PluginFactory) {
	r.mu.Lock()
	r.factories[name] = fn
	r.mu.Unlock()
}

// Build instantiates a FilterFactory for the named plugin type.
func (r *PluginRegistry) Build(pluginName string, cfg map[string]any) (FilterFactory, error) {
	r.mu.RLock()
	fn, ok := r.factories[pluginName]
	r.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("http plugin %q is not registered", pluginName)
	}
	return fn(cfg)
}

type compiledPlugin struct {
	spec    PluginSpec
	factory FilterFactory
}

type pipelineSnapshot struct {
	global []compiledPlugin
	domain []compiledPlugin
	route  []compiledPlugin
}

// DynamicPipeline manages Global / Domain / Route 3-level HTTP filter chains
// with lock-free atomic snapshot replacement.
type DynamicPipeline struct {
	registry *PluginRegistry
	snap     atomic.Pointer[pipelineSnapshot]
}

// NewDynamicPipeline creates an empty 3-level DynamicPipeline.
func NewDynamicPipeline(reg *PluginRegistry) *DynamicPipeline {
	if reg == nil {
		reg = NewPluginRegistry()
	}
	p := &DynamicPipeline{registry: reg}
	p.snap.Store(&pipelineSnapshot{})
	return p
}

// Sync atomically compiles and replaces the 3-level filter configuration.
func (p *DynamicPipeline) Sync(specs []PluginSpec) error {
	next := &pipelineSnapshot{}
	for _, s := range specs {
		var fac FilterFactory
		if !s.Disabled {
			var err error
			fac, err = p.registry.Build(s.Plugin, s.Config)
			if err != nil {
				return fmt.Errorf("plugin %q (%s): %w", s.Name, s.Plugin, err)
			}
		}
		cp := compiledPlugin{spec: s, factory: fac}
		switch s.Scope {
		case ScopeDomain:
			next.domain = append(next.domain, cp)
		case ScopeRoute:
			next.route = append(next.route, cp)
		default:
			next.global = append(next.global, cp)
		}
	}
	sortPlugins := func(items []compiledPlugin) {
		sort.SliceStable(items, func(i, j int) bool {
			if items[i].spec.Priority != items[j].spec.Priority {
				return items[i].spec.Priority < items[j].spec.Priority
			}
			return items[i].spec.Name < items[j].spec.Name
		})
	}
	sortPlugins(next.global)
	sortPlugins(next.domain)
	sortPlugins(next.route)
	p.snap.Store(next)
	return nil
}

// ResolveFactories resolves the effective ordered FilterFactory slice for a
// request's (host, routeName), merging Global -> Domain -> Route overrides and
// appending baseFactories (such as the terminal router filter).
func (p *DynamicPipeline) ResolveFactories(host, routeName string, baseFactories []FilterFactory) []FilterFactory {
	snap := p.snap.Load()
	if snap == nil {
		return baseFactories
	}
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.ToLower(strings.Trim(host, "[]"))

	effective := make(map[string]compiledPlugin)
	var order []string
	apply := func(cp compiledPlugin) {
		if _, exists := effective[cp.spec.Name]; !exists {
			order = append(order, cp.spec.Name)
		}
		effective[cp.spec.Name] = cp
	}

	for _, cp := range snap.global {
		apply(cp)
	}
	for _, cp := range snap.domain {
		if matchTarget(cp.spec.Targets, host, true) {
			apply(cp)
		}
	}
	for _, cp := range snap.route {
		if matchTarget(cp.spec.Targets, routeName, false) {
			apply(cp)
		}
	}

	var out []FilterFactory
	for _, name := range order {
		cp := effective[name]
		if cp.spec.Disabled || cp.factory == nil {
			continue
		}
		out = append(out, cp.factory)
	}
	out = append(out, baseFactories...)
	return out
}

func matchTarget(targets []string, val string, allowWildcard bool) bool {
	if len(targets) == 0 {
		return true
	}
	for _, t := range targets {
		t = strings.ToLower(strings.TrimSpace(t))
		if t == "*" || t == val {
			return true
		}
		if allowWildcard && strings.HasPrefix(t, "*.") && strings.HasSuffix(val, t[1:]) && len(val) > len(t[1:]) {
			return true
		}
	}
	return false
}

// Built-in pure-Go plugin: header_mutation
type headerMutationFilter struct {
	PassThroughFilter
	addReq map[string]string
	addRsp map[string]string
}

func newHeaderMutationPlugin(cfg map[string]any) (FilterFactory, error) {
	addReq := toStringMap(cfg["add_request_headers"])
	addRsp := toStringMap(cfg["add_response_headers"])
	return func() StreamFilter {
		return &headerMutationFilter{addReq: addReq, addRsp: addRsp}
	}, nil
}

func (f *headerMutationFilter) DecodeHeaders(_ *StreamContext, headers HeaderMap, _ bool) FilterHeadersStatus {
	for k, v := range f.addReq {
		headers.Set(k, v)
	}
	return ContinueHeaders
}

func (f *headerMutationFilter) EncodeHeaders(_ *StreamContext, headers HeaderMap, _ bool) FilterHeadersStatus {
	for k, v := range f.addRsp {
		headers.Set(k, v)
	}
	return ContinueHeaders
}

// Built-in pure-Go plugin: ip_restriction
type ipRestrictionFilter struct {
	PassThroughFilter
	deny map[string]struct{}
}

func newIPRestrictionPlugin(cfg map[string]any) (FilterFactory, error) {
	deny := make(map[string]struct{})
	if raw, ok := cfg["deny"].([]any); ok {
		for _, item := range raw {
			if s, ok := item.(string); ok && s != "" {
				deny[s] = struct{}{}
			}
		}
	}
	return func() StreamFilter {
		return &ipRestrictionFilter{deny: deny}
	}, nil
}

func (f *ipRestrictionFilter) DecodeHeaders(ctx *StreamContext, headers HeaderMap, _ bool) FilterHeadersStatus {
	ip := ""
	if realIP := strings.TrimSpace(headers.Get("x-real-ip")); realIP != "" {
		ip = realIP
	} else if xff := headers.Get("x-forwarded-for"); xff != "" {
		parts := strings.Split(xff, ",")
		ip = strings.TrimSpace(parts[len(parts)-1])
	} else if ctx != nil && ctx.StreamInfo != nil {
		ip = ctx.StreamInfo.DownstreamRemote
	}
	if h, _, err := net.SplitHostPort(ip); err == nil {
		ip = h
	}
	if _, blocked := f.deny[ip]; blocked {
		ctx.SendLocalReply(403, "forbidden by ip_restriction")
		return StopIterationHeaders
	}
	return ContinueHeaders
}

func toStringMap(v any) map[string]string {
	out := make(map[string]string)
	switch m := v.(type) {
	case map[string]string:
		for k, val := range m {
			out[k] = val
		}
	case map[string]any:
		for k, val := range m {
			out[k] = fmt.Sprint(val)
		}
	}
	return out
}
