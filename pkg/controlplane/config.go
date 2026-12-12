// Package controlplane holds configuration for the reference aigw-control-plane
// ingest and ledger process.
package controlplane

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"

	"go-voy/pkg/aigw"
)

// Config configures the reference control plane server.
type Config struct {
	Server struct {
		UsageAddress   string `yaml:"usage_address"`
		BillingAddress string `yaml:"billing_address"`
		SweepInterval  string `yaml:"sweep_interval"`
	} `yaml:"server"`
	Storage struct {
		Postgres struct {
			DSNEnv string `yaml:"dsn_env"`
		} `yaml:"postgres"`
	} `yaml:"storage"`
	TLS *struct {
		CAFile                   string `yaml:"ca_file"`
		CertFile                 string `yaml:"cert_file"`
		KeyFile                  string `yaml:"key_file"`
		RequireClientCertificate bool   `yaml:"require_client_certificate"`
	} `yaml:"tls"`
	Security *struct {
		AllowedProviderDomains []string    `yaml:"allowed_provider_domains"`
		BlockPrivateIPs        bool        `yaml:"block_private_ips"`
		NodeGrants             []NodeGrant `yaml:"node_grants"`
	} `yaml:"security"`
}

// BuildAuthorizer constructs a NodeAuthorizer from Security/TLS settings when
// configured, or returns nil when no restrictions are specified.
func (c *Config) BuildAuthorizer() *NodeAuthorizer {
	if c == nil {
		return nil
	}
	requireMTLS := c.TLS != nil && c.TLS.RequireClientCertificate
	if !requireMTLS && c.Security == nil {
		return nil
	}
	var (
		grants []NodeGrant
		policy aigw.BaseURLPolicy
	)
	if c.Security != nil {
		grants = c.Security.NodeGrants
		policy = aigw.BaseURLPolicy{
			AllowedDomains:  append([]string(nil), c.Security.AllowedProviderDomains...),
			BlockPrivateIPs: c.Security.BlockPrivateIPs,
		}
	}
	return NewNodeAuthorizer(requireMTLS, grants, policy)
}

// LoadConfig reads and validates a control-plane YAML config file.
func LoadConfig(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read controlplane config %q: %w", path, err)
	}
	var cfg Config
	if err := yaml.Unmarshal(b, &cfg); err != nil {
		return nil, fmt.Errorf("decode controlplane config: %w", err)
	}
	if cfg.Server.UsageAddress == "" {
		cfg.Server.UsageAddress = "0.0.0.0:18011"
	}
	if cfg.Server.BillingAddress == "" {
		cfg.Server.BillingAddress = "0.0.0.0:18012"
	}
	if cfg.Server.SweepInterval == "" {
		cfg.Server.SweepInterval = (10 * time.Second).String()
	}
	return &cfg, nil
}
