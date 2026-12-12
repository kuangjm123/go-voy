package hcm

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	voyhttp "go-voy/pkg/http"
	"go-voy/pkg/network"
)

// ParseCIDRs parses a list of CIDR ranges or bare IP addresses.
func ParseCIDRs(entries []string) ([]*net.IPNet, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	out := make([]*net.IPNet, 0, len(entries))
	for _, entry := range entries {
		s := strings.TrimSpace(entry)
		if s == "" {
			continue
		}
		if !strings.Contains(s, "/") {
			ip := net.ParseIP(s)
			if ip == nil {
				return nil, fmt.Errorf("invalid trusted proxy IP %q", entry)
			}
			bits := 128
			if ip.To4() != nil {
				bits = 32
			}
			out = append(out, &net.IPNet{IP: ip, Mask: net.CIDRMask(bits, bits)})
			continue
		}
		_, cidr, err := net.ParseCIDR(s)
		if err != nil {
			return nil, fmt.Errorf("invalid trusted proxy CIDR %q: %w", entry, err)
		}
		out = append(out, cidr)
	}
	return out, nil
}

// SanitizeForwardedHeaders strips untrusted client-forged X-Forwarded-* and
// X-Real-IP headers unless remoteAddr falls inside one of trustedNets.
// When len(trustedNets) == 0, existing headers are left untouched for backward
// compatibility.
func SanitizeForwardedHeaders(req *voyhttp.Request, remoteAddr string, trustedNets []*net.IPNet) {
	if req == nil || req.Headers == nil || len(trustedNets) == 0 {
		return
	}
	clientIPStr := extractHostIP(remoteAddr)
	ip := net.ParseIP(clientIPStr)
	trusted := false
	if ip != nil {
		for _, cidr := range trustedNets {
			if cidr.Contains(ip) {
				trusted = true
				break
			}
		}
	}
	if trusted {
		return
	}
	req.Headers.Del("X-Forwarded-For")
	req.Headers.Del("X-Forwarded-Proto")
	req.Headers.Del("X-Forwarded-Host")
	req.Headers.Del("X-Real-IP")
	if clientIPStr != "" {
		req.Headers.Set("X-Real-IP", clientIPStr)
	}
}

func extractHostIP(addr string) string {
	host, _, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err == nil {
		return host
	}
	return strings.TrimSpace(addr)
}

// HandleCORS evaluates optional CORS preflight (OPTIONS) requests before the
// HTTP filter chain runs so browsers do not fail on AI body validation or auth.
func HandleCORS(req *voyhttp.Request, cfg *CORSConfig) (bool, *voyhttp.Response) {
	if cfg == nil || req == nil || req.Headers == nil {
		return false, nil
	}
	if !strings.EqualFold(req.Method, "OPTIONS") {
		return false, nil
	}
	origin := req.Headers.Get("Origin")
	reqMethod := req.Headers.Get("Access-Control-Request-Method")
	if origin == "" || reqMethod == "" {
		return false, nil
	}
	headers := make(voyhttp.HeaderMap)
	allowOrigin := matchCORSOrigin(origin, cfg.AllowOrigins)
	if allowOrigin == "" {
		return true, &voyhttp.Response{StatusCode: 204, Headers: headers}
	}
	headers.Set("Access-Control-Allow-Origin", allowOrigin)
	headers.Set("Vary", "Origin")
	if len(cfg.AllowMethods) > 0 {
		headers.Set("Access-Control-Allow-Methods", strings.Join(cfg.AllowMethods, ", "))
	} else {
		headers.Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
	}
	if len(cfg.AllowHeaders) > 0 {
		headers.Set("Access-Control-Allow-Headers", strings.Join(cfg.AllowHeaders, ", "))
	} else if reqHdr := req.Headers.Get("Access-Control-Request-Headers"); reqHdr != "" {
		headers.Set("Access-Control-Allow-Headers", reqHdr)
	}
	if cfg.MaxAge > 0 {
		headers.Set("Access-Control-Max-Age", strconv.Itoa(cfg.MaxAge))
	}
	if cfg.AllowCredentials && allowOrigin != "*" {
		headers.Set("Access-Control-Allow-Credentials", "true")
	}
	return true, &voyhttp.Response{StatusCode: 204, Headers: headers}
}

// ApplyCORSHeaders appends configured CORS response headers when the request
// origin is allowed.
func ApplyCORSHeaders(req *voyhttp.Request, resp *voyhttp.Response, cfg *CORSConfig) {
	if cfg == nil || req == nil || resp == nil || req.Headers == nil {
		return
	}
	origin := req.Headers.Get("Origin")
	if origin == "" {
		return
	}
	allowOrigin := matchCORSOrigin(origin, cfg.AllowOrigins)
	if allowOrigin == "" {
		return
	}
	if resp.Headers == nil {
		resp.Headers = make(voyhttp.HeaderMap)
	}
	resp.Headers.Set("Access-Control-Allow-Origin", allowOrigin)
	resp.Headers.Set("Vary", "Origin")
	if len(cfg.ExposeHeaders) > 0 {
		resp.Headers.Set("Access-Control-Expose-Headers", strings.Join(cfg.ExposeHeaders, ", "))
	}
	if cfg.AllowCredentials && allowOrigin != "*" {
		resp.Headers.Set("Access-Control-Allow-Credentials", "true")
	}
}

func matchCORSOrigin(origin string, allowed []string) string {
	for _, a := range allowed {
		if a == "*" {
			return "*"
		}
		if strings.EqualFold(strings.TrimSpace(a), origin) {
			return origin
		}
	}
	return ""
}

func setConnReadTimeout(conn network.Connection, d time.Duration) {
	setter, ok := conn.(readDeadlineSetter)
	if !ok {
		return
	}
	if d <= 0 {
		_ = setter.SetReadDeadline(time.Time{})
		return
	}
	_ = setter.SetReadDeadline(time.Now().Add(d))
}
