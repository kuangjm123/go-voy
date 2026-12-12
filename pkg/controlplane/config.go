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
		HealthAddress  string `yaml:"health_address"`
		SweepInterval  string `yaml:"sweep_interval"`
	} `yaml:"server"`
	Storage struct {
		Postgres struct {
			DSNEnv          string `yaml:"dsn_env"`
			AutoMigrate     *bool  `yaml:"auto_migrate"`
			Require         bool   `yaml:"require"`
			MaxOpenConns    int    `yaml:"max_open_conns"`
			MaxIdleConns    int    `yaml:"max_idle_conns"`
			ConnMaxLifetime string `yaml:"conn_max_lifetime"`
			PingTimeout     string `yaml:"ping_timeout"`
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

// ApplyDefaults populates zero fields with production defaults.
func (c *Config) ApplyDefaults() {
	if c == nil {
		return
	}
	if c.Server.UsageAddress == "" {
		c.Server.UsageAddress = "0.0.0.0:18011"
	}
	if c.Server.BillingAddress == "" {
		c.Server.BillingAddress = "0.0.0.0:18012"
	}
	if c.Server.HealthAddress == "" {
		c.Server.HealthAddress = "0.0.0.0:18080"
	}
	if c.Server.SweepInterval == "" {
		c.Server.SweepInterval = (10 * time.Second).String()
	}
	if c.Storage.Postgres.DSNEnv == "" {
		c.Storage.Postgres.DSNEnv = "AIGW_POSTGRES_DSN"
	}
	if c.Storage.Postgres.MaxOpenConns <= 0 {
		c.Storage.Postgres.MaxOpenConns = 25
	}
	if c.Storage.Postgres.MaxIdleConns <= 0 {
		c.Storage.Postgres.MaxIdleConns = 10
	}
	if c.Storage.Postgres.ConnMaxLifetime == "" {
		c.Storage.Postgres.ConnMaxLifetime = (30 * time.Minute).String()
	}
	if c.Storage.Postgres.PingTimeout == "" {
		c.Storage.Postgres.PingTimeout = (5 * time.Second).String()
	}
}

// PostgresAutoMigrate reports whether Schema Init should run on startup (defaults true).
func (c *Config) PostgresAutoMigrate() bool {
	if c == nil || c.Storage.Postgres.AutoMigrate == nil {
		return true
	}
	return *c.Storage.Postgres.AutoMigrate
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
	cfg.ApplyDefaults()
	return &cfg, nil
}
