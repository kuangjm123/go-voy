package decode

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	tlsv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/transport_sockets/tls/v3"
	"google.golang.org/protobuf/proto"

	"go-voy/pkg/secret"
)

// Secret decodes an envoy.extensions.transport_sockets.tls.v3.Secret into a
// secret.Entry. Only inline DataSource payloads are permitted (Filename is
// rejected to prevent SDS-driven arbitrary file reads on the data plane).
func Secret(msg proto.Message) (secret.Entry, error) {
	s, ok := msg.(*tlsv3.Secret)
	if !ok || s == nil {
		return secret.Entry{}, fmt.Errorf("sds: expected *tlsv3.Secret, got %T", msg)
	}
	name := s.GetName()
	if name == "" {
		return secret.Entry{}, fmt.Errorf("sds: secret name is required")
	}

	switch t := s.GetType().(type) {
	case *tlsv3.Secret_GenericSecret:
		if t.GenericSecret == nil {
			return secret.Entry{}, fmt.Errorf("sds %q: empty generic_secret", name)
		}
		raw, err := readInlineDataSource(t.GenericSecret.GetSecret(), "generic_secret.secret")
		if err != nil {
			return secret.Entry{}, fmt.Errorf("sds %q: %w", name, err)
		}
		if len(raw) == 0 {
			return secret.Entry{}, fmt.Errorf("sds %q: generic_secret payload is empty", name)
		}
		entry := secret.Entry{
			Name:    name,
			Kind:    secret.KindGeneric,
			Generic: raw,
		}
		entry.SetDigest(secret.ComputeDigest(secret.KindGeneric, raw))
		return entry, nil

	case *tlsv3.Secret_TlsCertificate:
		if t.TlsCertificate == nil {
			return secret.Entry{}, fmt.Errorf("sds %q: empty tls_certificate", name)
		}
		certPEM, err := readInlineDataSource(t.TlsCertificate.GetCertificateChain(), "tls_certificate.certificate_chain")
		if err != nil {
			return secret.Entry{}, fmt.Errorf("sds %q: %w", name, err)
		}
		keyPEM, err := readInlineDataSource(t.TlsCertificate.GetPrivateKey(), "tls_certificate.private_key")
		if err != nil {
			return secret.Entry{}, fmt.Errorf("sds %q: %w", name, err)
		}
		cert, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			return secret.Entry{}, fmt.Errorf("sds %q: invalid x509 key pair", name)
		}
		entry := secret.Entry{
			Name: name,
			Kind: secret.KindTLSCertificate,
			Cert: cert,
		}
		entry.SetDigest(secret.ComputeDigest(secret.KindTLSCertificate, certPEM, keyPEM))
		return entry, nil

	case *tlsv3.Secret_ValidationContext:
		if t.ValidationContext == nil {
			return secret.Entry{}, fmt.Errorf("sds %q: empty validation_context", name)
		}
		caPEM, err := readInlineDataSource(t.ValidationContext.GetTrustedCa(), "validation_context.trusted_ca")
		if err != nil {
			return secret.Entry{}, fmt.Errorf("sds %q: %w", name, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return secret.Entry{}, fmt.Errorf("sds %q: invalid PEM in trusted_ca", name)
		}
		entry := secret.Entry{
			Name:    name,
			Kind:    secret.KindValidationContext,
			RootCAs: pool,
		}
		entry.SetDigest(secret.ComputeDigest(secret.KindValidationContext, caPEM))
		return entry, nil

	default:
		return secret.Entry{}, fmt.Errorf("sds %q: unsupported secret type %T", name, t)
	}
}

func readInlineDataSource(ds *corev3.DataSource, field string) ([]byte, error) {
	if ds == nil {
		return nil, fmt.Errorf("%s is required", field)
	}
	switch src := ds.GetSpecifier().(type) {
	case *corev3.DataSource_InlineBytes:
		if len(src.InlineBytes) == 0 {
			return nil, fmt.Errorf("%s inline_bytes is empty", field)
		}
		return append([]byte(nil), src.InlineBytes...), nil
	case *corev3.DataSource_InlineString:
		if src.InlineString == "" {
			return nil, fmt.Errorf("%s inline_string is empty", field)
		}
		return []byte(src.InlineString), nil
	case *corev3.DataSource_Filename:
		return nil, fmt.Errorf("%s filename data source is forbidden over SDS", field)
	default:
		return nil, fmt.Errorf("%s has unsupported data source %T", field, src)
	}
}
