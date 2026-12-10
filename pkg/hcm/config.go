package hcm

import (
	"time"

	"go-voy/pkg/config"
)

// Config is the HTTP connection manager configuration. It mirrors the subset
// of envoy.extensions.filters.network.http_connection_manager.v3 that this
// framework supports.
type Config struct {
	StatPrefix      string                    `yaml:"stat_prefix"`
	ServerName      string                    `yaml:"server_name"`
	RequestTimeout  config.Duration           `yaml:"request_timeout"`
	MaxRequestBytes int                       `yaml:"max_request_bytes"`
	RouteConfig     *config.RouteConfig       `yaml:"route_config"`
	RDS             *config.ConfigSource      `yaml:"rds"`
	HTTPFilters     []config.HTTPFilterConfig `yaml:"http_filters"`
	AccessLog       []config.AccessLogConfig  `yaml:"access_log"`
}

// ApplyDefaults fills in connection manager defaults.
func (c *Config) ApplyDefaults() {
	if c.StatPrefix == "" {
		c.StatPrefix = "ingress_http"
	}
	if c.RequestTimeout == 0 {
		c.RequestTimeout = config.Duration(15 * time.Second)
	}
	if c.MaxRequestBytes <= 0 {
		c.MaxRequestBytes = 1024 * 1024
	}
}
