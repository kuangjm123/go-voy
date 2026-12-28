package hcm

import (
	"fmt"
	"time"

	"gopkg.in/yaml.v3"

	"go-voy/pkg/config"
	voyhttp "go-voy/pkg/http"
)

// ADSBool accepts either a YAML boolean (`ads: true`) or an empty Envoy-style
// mapping (`ads: {}`) as true.
type ADSBool bool

// UnmarshalYAML implements yaml.Unmarshaler.
func (b *ADSBool) UnmarshalYAML(node *yaml.Node) error {
	switch node.Kind {
	case yaml.MappingNode:
		*b = true
		return nil
	case yaml.ScalarNode:
		var v bool
		if err := node.Decode(&v); err != nil {
			return err
		}
		*b = ADSBool(v)
		return nil
	default:
		return fmt.Errorf("ads must be boolean or mapping")
	}
}

// RDSConfig configures dynamic RouteConfiguration discovery over ADS.
type RDSConfig struct {
	RouteConfigName string  `yaml:"route_config_name"`
	ADS             ADSBool `yaml:"ads"`
}

// CORSConfig configures optional browser CORS preflight and response headers.
type CORSConfig struct {
	AllowOrigins     []string `yaml:"allow_origins"`
	AllowMethods     []string `yaml:"allow_methods"`
	AllowHeaders     []string `yaml:"allow_headers"`
	ExposeHeaders    []string `yaml:"expose_headers"`
	MaxAge           int      `yaml:"max_age"`
	AllowCredentials bool     `yaml:"allow_credentials"`
}

// Config is the HTTP connection manager configuration. It mirrors the subset
// of envoy.extensions.filters.network.http_connection_manager.v3 that this
// framework supports.
type Config struct {
	StatPrefix        string                    `yaml:"stat_prefix"`
	ServerName        string                    `yaml:"server_name"`
	RequestTimeout    config.Duration           `yaml:"request_timeout"`
	HeaderReadTimeout config.Duration           `yaml:"header_read_timeout"`
	IdleTimeout       config.Duration           `yaml:"idle_timeout"`
	MaxHeaderBytes    int                       `yaml:"max_header_bytes"`
	MaxRequestBytes   int                       `yaml:"max_request_bytes"`
	DynamicPipeline   *voyhttp.DynamicPipeline  `yaml:"-"`
	SnapshotLoader    func() any                `yaml:"-"`
	TrustedProxies    []string                  `yaml:"trusted_proxies"`
	CORS              *CORSConfig               `yaml:"cors"`
	RouteConfig       *config.RouteConfig       `yaml:"route_config"`
	RDS               *RDSConfig                `yaml:"rds"`
	HTTPFilters       []config.HTTPFilterConfig `yaml:"http_filters"`
	AccessLog         []config.AccessLogConfig  `yaml:"access_log"`
}

// ApplyDefaults fills in connection manager defaults.
func (c *Config) ApplyDefaults() {
	if c.StatPrefix == "" {
		c.StatPrefix = "ingress_http"
	}
	if c.RequestTimeout == 0 {
		c.RequestTimeout = config.Duration(15 * time.Second)
	}
	if c.HeaderReadTimeout == 0 {
		c.HeaderReadTimeout = config.Duration(10 * time.Second)
	}
	if c.IdleTimeout == 0 {
		c.IdleTimeout = config.Duration(60 * time.Second)
	}
	if c.MaxHeaderBytes <= 0 {
		c.MaxHeaderBytes = 64 * 1024
	}
	if c.MaxRequestBytes <= 0 {
		c.MaxRequestBytes = 1024 * 1024
	}
}
