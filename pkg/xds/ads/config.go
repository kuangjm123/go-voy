package ads

import (
	"errors"
	"fmt"
	"net"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"go-voy/pkg/xds"
)

// Defaults for Config zero fields. Exposed as constants so tests can pin
// them and the admin output can stay stable.
const (
	DefaultInitialFetchTimeout = 15 * time.Second
	DefaultInboxSize           = 32
	DefaultBackoffBase         = 1 * time.Second
	DefaultBackoffMax          = 30 * time.Second
)

// Config is the local bootstrap configuration for the ADS client. It never
// comes from xDS itself (design doc §8): address, TLS material and node
// identity are process startup inputs, not dynamic resources.
type Config struct {
	// Node identifies this data plane instance to the control plane. Sent
	// on the first DiscoveryRequest of every stream.
	Node *corev3.Node

	// Address of the ADS management server, host:port.
	Address string

	// Creds are the transport credentials. Nil means insecure, which is
	// only acceptable in tests; production loads mTLS material locally and
	// injects it here.
	Creds credentials.TransportCredentials

	// DialOptions are appended to the gRPC dial options. Tests use it to
	// inject a bufconn dialer (see pkg/xds/ads/fake); production leaves it
	// empty.
	DialOptions []grpc.DialOption

	// Subs is the initial subscription set, one entry per type URL.
	Subs []Subscription

	// Applier receives decoded resource sets.
	Applier Applier

	// Factory decodes Any payloads into typed messages.
	Factory MessageFactory

	// Required lists type URLs that gate Client.Ready. Every entry must
	// also appear in Subs.
	Required []xds.TypeURL

	// InitialFetchTimeout bounds the wait for the first ACK of each
	// required type. Zero means DefaultInitialFetchTimeout. Exceeding it
	// does not stop the client; it only reports Ready() == false.
	InitialFetchTimeout time.Duration

	// InboxSize bounds the response queue between the receiver goroutine
	// and the coordinator loop. Zero means DefaultInboxSize. When the
	// inbox is full the client drops the stream and reconnects: a config
	// stream must never silently skip responses.
	InboxSize int

	// BackoffBase and BackoffMax bound the reconnect backoff, which also
	// carries jitter. Zero means the respective default.
	BackoffBase time.Duration
	BackoffMax  time.Duration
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
}

// Validate checks the invariants that do not depend on defaults: call
// ApplyDefaults first for a fully populated config.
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
	if len(c.Subs) == 0 {
		return errors.New("ads: at least one subscription is required")
	}
	subTypes := make(map[xds.TypeURL]struct{}, len(c.Subs))
	for i, sub := range c.Subs {
		if sub.TypeURL == "" {
			return fmt.Errorf("ads: subs[%d]: type_url is required", i)
		}
		if _, ok := subTypes[sub.TypeURL]; ok {
			return fmt.Errorf("ads: subs[%d]: duplicate subscription for %q", i, sub.TypeURL)
		}
		subTypes[sub.TypeURL] = struct{}{}
	}
	for i, typeURL := range c.Required {
		if typeURL == "" {
			return fmt.Errorf("ads: required[%d]: type_url is required", i)
		}
		if _, ok := subTypes[typeURL]; !ok {
			return fmt.Errorf("ads: required[%d]: %q has no subscription", i, typeURL)
		}
	}
	if c.Applier == nil {
		return errors.New("ads: applier is required")
	}
	if c.Factory == nil {
		return errors.New("ads: factory is required")
	}
	if (c.BackoffBase == 0) != (c.BackoffMax == 0) {
		return errors.New("ads: backoff base and max must be set together")
	}
	if c.BackoffBase > 0 && c.BackoffMax < c.BackoffBase {
		return fmt.Errorf("ads: backoff max (%s) must be >= base (%s)", c.BackoffMax, c.BackoffBase)
	}
	return nil
}
