package ads

import (
	"errors"
	"fmt"
	"net"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// Defaults for Config zero fields.
const (
	DefaultInitialFetchTimeout = 15 * time.Second
	DefaultInboxSize           = 32
	DefaultBackoffBase         = 10 * time.Millisecond
	DefaultBackoffMax          = 15 * time.Second
	DefaultMaxRecvMsgSize      = 128 * 1024 * 1024 // 128 MiB
)

// Config is the local bootstrap configuration for the Delta ADS client.
type Config struct {
	// Node identifies this data plane instance to the control plane. Sent on
	// the first DeltaDiscoveryRequest of every stream.
	Node *corev3.Node

	// Address of the Delta ADS management server, host:port.
	Address string

	// Creds are the transport credentials (mTLS in production, insecure in tests).
	Creds credentials.TransportCredentials

	// DialOptions are appended to gRPC dial options (e.g. bufconn dialer in tests).
	DialOptions []grpc.DialOption

	// Applier installs decoded incremental Delta frames.
	Applier DeltaApplier

	// InitialFetchTimeout bounds the wait for the first non-error response.
	InitialFetchTimeout time.Duration

	// InboxSize bounds the buffered response channel between receiver and loop.
	InboxSize int

	// BackoffBase and BackoffMax bound reconnect backoff (with ±20% jitter).
	BackoffBase time.Duration
	BackoffMax  time.Duration

	// MaxRecvMsgSize overrides gRPC's default 4 MiB receive limit for large
	// initial snapshots.
	MaxRecvMsgSize int
}

// ApplyDefaults fills zero fields.
func (c *Config) ApplyDefaults() {
	if c.InitialFetchTimeout == 0 {
		c.InitialFetchTimeout = DefaultInitialFetchTimeout
	}
	if c.InboxSize == 0 {
		c.InboxSize = DefaultInboxSize
	}
	if c.BackoffBase == 0 {
		c.BackoffBase = DefaultBackoffBase
	}
	if c.BackoffMax == 0 {
		c.BackoffMax = DefaultBackoffMax
	}
	if c.MaxRecvMsgSize == 0 {
		c.MaxRecvMsgSize = DefaultMaxRecvMsgSize
	}
}

// Validate checks configuration invariants after ApplyDefaults.
func (c *Config) Validate() error {
	if c.Node == nil {
		return errors.New("ads: node is required")
	}
	if c.Node.Id == "" || c.Node.Cluster == "" {
		return errors.New("ads: node.id and node.cluster are required")
	}
	if c.Address == "" {
		return errors.New("ads: address is required")
	}
	if _, _, err := net.SplitHostPort(c.Address); err != nil {
		return fmt.Errorf("ads: invalid address %q: %w", c.Address, err)
	}
	if c.Applier == nil {
		return errors.New("ads: applier is required")
	}
	if (c.BackoffBase == 0) != (c.BackoffMax == 0) {
		return errors.New("ads: backoff base and max must be set together")
	}
	if c.BackoffBase > 0 && c.BackoffMax < c.BackoffBase {
		return fmt.Errorf("ads: backoff max (%s) must be >= base (%s)", c.BackoffMax, c.BackoffBase)
	}
	return nil
}
