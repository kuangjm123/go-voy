package aigw

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"
)

// BaseURLPolicy restricts upstream provider base_url values and endpoint
// targets to mitigate SSRF from dynamic control-plane configuration.
type BaseURLPolicy struct {
	AllowedDomains  []string
	BlockPrivateIPs bool
}

// Validate checks rawURL against the HTTPS origin, private/metadata IP, and
// allowed-domain rules.
func (p BaseURLPolicy) Validate(rawURL string) error {
	u, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("base_url %q: %w", rawURL, err)
	}
	if u.Scheme != "https" || u.Hostname() == "" {
		return fmt.Errorf("base_url %q must be an https origin", rawURL)
	}
	if u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("base_url %q must be origin-only without path/query/userinfo", rawURL)
	}
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	if p.BlockPrivateIPs {
		if err := ValidateEndpointHost(host, true); err != nil {
			return fmt.Errorf("base_url %q: %w", rawURL, err)
		}
	}
	if len(p.AllowedDomains) > 0 && !matchAllowedDomain(host, p.AllowedDomains) {
		return fmt.Errorf("base_url %q host %q is not in allowed_provider_domains", rawURL, host)
	}
	return nil
}

// ValidateEndpointHost blocks loopback, RFC1918/ULA private, link-local
// metadata, and unspecified/multicast addresses when blockPrivateIPs is true.
func ValidateEndpointHost(host string, blockPrivateIPs bool) error {
	if !blockPrivateIPs {
		return nil
	}
	h := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	if h == "" {
		return errors.New("endpoint host is empty")
	}
	if h == "localhost" || strings.HasSuffix(h, ".localhost") ||
		h == "metadata.google.internal" || h == "metadata.internal" {
		return fmt.Errorf("endpoint host %q is blocked by private/metadata SSRF policy", host)
	}
	if ip := net.ParseIP(h); ip != nil {
		if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() ||
			ip.IsLinkLocalMulticast() || ip.IsUnspecified() || ip.IsMulticast() {
			return fmt.Errorf("endpoint IP %q is blocked by private/metadata SSRF policy", host)
		}
	}
	return nil
}

func matchAllowedDomain(host string, allowed []string) bool {
	for _, raw := range allowed {
		pat := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(raw), "."))
		if pat == "" {
			continue
		}
		if strings.HasPrefix(pat, "*.") {
			suffix := pat[1:] // ".domain.tld"
			if len(host) > len(suffix) && strings.HasSuffix(host, suffix) {
				return true
			}
			continue
		}
		if host == pat {
			return true
		}
	}
	return false
}

// SecurityPolicy enforces data-plane SSRF, payload, and fallback bounds.
type SecurityPolicy struct {
	BaseURL             BaseURLPolicy
	RequireAuth         bool
	MaxJSONDepth        int
	MaxModelLength      int
	MaxFallbackAttempts int
	MaxRetryAfter       time.Duration
}
