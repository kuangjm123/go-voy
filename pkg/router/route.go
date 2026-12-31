package router

import (
	"fmt"
	"net"
	"regexp"
	"strings"
	"time"

	"go-voy/pkg/config"
	voyhttp "go-voy/pkg/http"
)

// Route is the compiled action for one match. Matching details stay private;
// filters and access logs consume the exported action fields.
type Route struct {
	Name        string
	VirtualHost string
	Cluster     string
	Timeout     config.Duration

	RetryPolicy *config.RetryPolicy
	AI          *config.AIRouteConfig

	PrefixRewrite string
	HostRewrite   string

	RequestHeadersToAdd     map[string]string
	RequestHeadersToRemove  []string
	ResponseHeadersToAdd    map[string]string
	ResponseHeadersToRemove []string

	match routeMatch
}

// MatchedPrefix returns the configured prefix matcher string for this route.
func (r *Route) MatchedPrefix() string {
	if r == nil {
		return ""
	}
	return r.match.prefix
}

type routeMatch struct {
	prefix  string
	path    string
	regex   *regexp.Regexp
	headers []headerMatcher
}

type headerMatcher struct {
	name    string
	exact   string
	prefix  string
	suffix  string
	regex   *regexp.Regexp
	present *bool
}

type virtualHost struct {
	name    string
	domains []string
	routes  []*Route
}

// Provider is a static route table. It maps to Envoy's RouteConfigProvider;
// the RDS variant can implement the same Match surface later.
type Provider struct {
	virtualHosts []*virtualHost
}

// NewProvider compiles a static route config.
// 路由的是入站的 HTTP 请求（L7 流量），最终把一个请求映射到某个 upstream cluster（后端服务集群）
func NewProvider(cfg *config.RouteConfig) (*Provider, error) {
	if cfg == nil {
		return nil, fmt.Errorf("router: route_config is required")
	}
	p := &Provider{}
	for i, vhCfg := range cfg.VirtualHosts {
		if len(vhCfg.Domains) == 0 {
			return nil, fmt.Errorf("router: virtual_hosts[%d] %q has no domains", i, vhCfg.Name)
		}
		vh := &virtualHost{name: vhCfg.Name, domains: append([]string(nil), vhCfg.Domains...)}
		for j, rCfg := range vhCfg.Routes {
			r, err := compileRoute(vhCfg.Name, rCfg)
			if err != nil {
				return nil, fmt.Errorf("router: virtual_hosts[%d].routes[%d]: %w", i, j, err)
			}
			vh.routes = append(vh.routes, r)
		}
		p.virtualHosts = append(p.virtualHosts, vh)
	}
	return p, nil
}

func compileRoute(virtualHost string, cfg config.Route) (*Route, error) {
	r := &Route{
		Name:                    cfg.Name,
		VirtualHost:             virtualHost,
		Cluster:                 cfg.Route.Cluster,
		Timeout:                 cfg.Route.Timeout,
		RetryPolicy:             cfg.Route.RetryPolicy,
		AI:                      cfg.Route.AI,
		PrefixRewrite:           cfg.Route.PrefixRewrite,
		HostRewrite:             cfg.Route.HostRewrite,
		RequestHeadersToAdd:     cfg.Route.RequestHeadersToAdd,
		RequestHeadersToRemove:  cfg.Route.RequestHeadersToRemove,
		ResponseHeadersToAdd:    cfg.Route.ResponseHeadersToAdd,
		ResponseHeadersToRemove: cfg.Route.ResponseHeadersToRemove,
	}
	if r.Name == "" {
		r.Name = fmt.Sprintf("%s/%s", virtualHost, cfg.Match.Prefix)
	}
	r.match.prefix = cfg.Match.Prefix
	r.match.path = cfg.Match.Path
	if cfg.Match.Regex != "" {
		re, err := regexp.Compile(cfg.Match.Regex)
		if err != nil {
			return nil, fmt.Errorf("invalid regex %q: %w", cfg.Match.Regex, err)
		}
		r.match.regex = re
	}
	for _, hm := range cfg.Match.Headers {
		matcher := headerMatcher{
			name:    hm.Name,
			exact:   hm.ExactMatch,
			prefix:  hm.PrefixMatch,
			suffix:  hm.SuffixMatch,
			present: hm.PresentMatch,
		}
		if hm.RegexMatch != "" {
			re, err := regexp.Compile(hm.RegexMatch)
			if err != nil {
				return nil, fmt.Errorf("invalid header regex %q: %w", hm.RegexMatch, err)
			}
			matcher.regex = re
		}
		r.match.headers = append(r.match.headers, matcher)
	}
	return r, nil
}

// Match returns the first route whose virtual host and match conditions apply.
func (p *Provider) Match(req *voyhttp.Request) *Route {
	host := requestHost(req)
	for _, vh := range p.virtualHosts {
		if !domainMatches(vh.domains, host) {
			continue
		}
		for _, r := range vh.routes {
			if r.matches(req) {
				return r
			}
		}
	}
	return nil
}

func requestHost(req *voyhttp.Request) string {
	host := req.Host
	if host == "" {
		host = req.Headers.Get("Host")
	}
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	return strings.ToLower(host)
}

func domainMatches(domains []string, host string) bool {
	for _, domain := range domains {
		domain = strings.ToLower(domain)
		switch {
		case domain == "*":
			return true
		case strings.HasPrefix(domain, "*."):
			if host == domain[2:] || strings.HasSuffix(host, domain[1:]) {
				return true
			}
		default:
			if host == domain {
				return true
			}
		}
	}
	return false
}

func (r *Route) matches(req *voyhttp.Request) bool {
	path := req.Path
	if i := strings.IndexByte(path, '?'); i >= 0 {
		path = path[:i]
	}
	switch {
	case r.match.path != "" && path != r.match.path:
		return false
	case r.match.regex != nil && !r.match.regex.MatchString(path):
		return false
	case r.match.prefix != "" && !strings.HasPrefix(path, r.match.prefix):
		return false
	}
	for _, hm := range r.match.headers {
		value := req.Headers.Get(hm.name)
		if hm.present != nil {
			if *hm.present != (value != "") {
				return false
			}
			continue
		}
		if hm.exact != "" && value != hm.exact {
			return false
		}
		if hm.prefix != "" && !strings.HasPrefix(value, hm.prefix) {
			return false
		}
		if hm.suffix != "" && !strings.HasSuffix(value, hm.suffix) {
			return false
		}
		if hm.regex != nil && !hm.regex.MatchString(value) {
			return false
		}
	}
	return true
}

// MaxRouteTimeout returns the route name and longest explicit Timeout across
// all compiled virtual hosts, or ("", 0) if no route sets a positive timeout.
func (p *Provider) MaxRouteTimeout() (string, time.Duration) {
	if p == nil {
		return "", 0
	}
	var maxName string
	var maxDur time.Duration
	for _, vh := range p.virtualHosts {
		for _, r := range vh.routes {
			if r == nil {
				continue
			}
			if d := r.Timeout.Std(); d > maxDur {
				maxDur = d
				maxName = r.Name
			}
		}
	}
	return maxName, maxDur
}
