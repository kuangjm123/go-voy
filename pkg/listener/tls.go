package listener

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"strings"

	"go-voy/pkg/secret"
)

// TLSConfig configures downstream TLS/mTLS termination on a Listener with
// support for dynamic zero-downtime certificate rotation from SDS secret.Store.
type TLSConfig struct {
	Enabled                 bool
	CertFile                string
	KeyFile                 string
	CAFile                  string
	ServerCertificateSecret string
	ValidationContextSecret string
	RequireClientCert       bool
	ALPNProtocols           []string
	MinVersion              string
	Secrets                 *secret.Store
}

// BuildDownstreamTLSConfig constructs a *tls.Config whose GetConfigForClient
// callback resolves the latest server certificate and client CA bundle from
// SDS secrets on every new TLS handshake.
func BuildDownstreamTLSConfig(cfg *TLSConfig) (*tls.Config, error) {
	if cfg == nil || !cfg.Enabled {
		return nil, nil
	}

	var staticCert *tls.Certificate
	if cfg.ServerCertificateSecret == "" {
		if cfg.CertFile == "" || cfg.KeyFile == "" {
			return nil, fmt.Errorf("listener tls: server_certificate_secret or cert_file/key_file is required")
		}
		cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("listener tls: load keypair: %w", err)
		}
		staticCert = &cert
	} else if cfg.Secrets == nil {
		return nil, fmt.Errorf("listener tls: secret store is required for %q", cfg.ServerCertificateSecret)
	}

	var staticCA *x509.CertPool
	if cfg.CAFile != "" {
		caBytes, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("listener tls: read ca_file %q: %w", cfg.CAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caBytes) {
			return nil, fmt.Errorf("listener tls: parse ca_file %q failed", cfg.CAFile)
		}
		staticCA = pool
	}

	minVer := uint16(tls.VersionTLS12)
	if strings.EqualFold(cfg.MinVersion, "TLS13") {
		minVer = tls.VersionTLS13
	}

	nextProtos := append([]string(nil), cfg.ALPNProtocols...)
	if len(nextProtos) == 0 {
		nextProtos = []string{"h2", "http/1.1"}
	}

	clientAuth := tls.NoClientCert
	if cfg.RequireClientCert || cfg.ValidationContextSecret != "" || staticCA != nil {
		clientAuth = tls.RequireAndVerifyClientCert
	}

	baseCfg := &tls.Config{
		MinVersion: minVer,
		NextProtos: nextProtos,
		ClientAuth: clientAuth,
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			var cert tls.Certificate
			if cfg.ServerCertificateSecret != "" {
				c, _, ok := cfg.Secrets.GetTLSCertificate(cfg.ServerCertificateSecret)
				if !ok {
					return nil, fmt.Errorf("listener tls: server certificate secret %q not ready", cfg.ServerCertificateSecret)
				}
				cert = c
			} else if staticCert != nil {
				cert = *staticCert
			}

			clientCAs := staticCA
			if cfg.ValidationContextSecret != "" {
				if cfg.Secrets == nil {
					return nil, fmt.Errorf("listener tls: secret store unavailable for validation_context %q", cfg.ValidationContextSecret)
				}
				pool, _, ok := cfg.Secrets.GetValidationContext(cfg.ValidationContextSecret)
				if !ok {
					return nil, fmt.Errorf("listener tls: validation_context secret %q not ready", cfg.ValidationContextSecret)
				}
				clientCAs = pool
			}

			return &tls.Config{
				MinVersion:   minVer,
				Certificates: []tls.Certificate{cert},
				ClientCAs:    clientCAs,
				ClientAuth:   clientAuth,
				NextProtos:   nextProtos,
			}, nil
		},
	}
	return baseCfg, nil
}
