package ads

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	discoveryv3 "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/anypb"

	"go-voy/pkg/stats"
	"go-voy/pkg/xds"
)

// adsStream is the generated client stream type alias.
type adsStream = discoveryv3.AggregatedDiscoveryService_StreamAggregatedResourcesClient

// setNamesRequest is one SetResourceNames call queued for the Run loop, so
// the single-sender discipline survives calls from other goroutines.
type setNamesRequest struct {
	typeURL xds.TypeURL
	names   []string
}

// Client is a SotW ADS client. One instance owns one management server
// connection and one stream at a time.
type Client struct {
	cfg     Config
	metrics *clientMetrics // nil when constructed without a registry

	// states is the ordered per-type state machine. The Run loop goroutine
	// writes it under stateMu; Ready and StateSnapshot read under the same
	// lock. Within the Run loop itself no other synchronization exists.
	states []*subState
	byType map[xds.TypeURL]*subState // immutable after New

	stateMu       sync.RWMutex
	fetchTimedOut bool

	// ctrl carries SetResourceNames calls into the Run loop.
	ctrl chan setNamesRequest
}

// New validates the configuration and builds the client. Call Run to start
// it; a config error must fail construction, never silently degrade.
func New(cfg Config, registry *stats.Registry) (*Client, error) {
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	c := &Client{
		cfg:     cfg,
		metrics: newClientMetrics(registry, cfg.Subs),
		byType:  make(map[xds.TypeURL]*subState, len(cfg.Subs)),
		ctrl:    make(chan setNamesRequest, 16),
	}
	requiredSet := make(map[xds.TypeURL]bool, len(cfg.Required))
	for _, t := range cfg.Required {
		requiredSet[t] = true
	}
	for _, sub := range cfg.Subs {
		if requiredSet[sub.TypeURL] {
			sub.Required = true
		}
		st := &subState{spec: sub}
		c.states = append(c.states, st)
		c.byType[sub.TypeURL] = st
	}
	return c, nil
}

// Run connects to the management server and keeps a stream alive until ctx
// is canceled. It returns only on ctx cancellation; every stream-level
// failure is retried with backoff. last-known-good is untouched by
// reconnects: no Applier call is ever made to "clear" configuration.
func (c *Client) Run(ctx context.Context) error {
	creds := c.cfg.Creds
	if creds == nil {
		creds = insecure.NewCredentials()
	}
	opts := append([]grpc.DialOption{grpc.WithTransportCredentials(creds)}, c.cfg.DialOptions...)
	conn, err := grpc.NewClient(c.cfg.Address, opts...)
	if err != nil {
		return fmt.Errorf("ads: dial %s: %w", c.cfg.Address, err)
	}
	defer conn.Close()

	// The initial fetch deadline is a one-shot observation, not a stop:
	// exceeding it only marks the sync as stalled while retries continue.
	if c.cfg.InitialFetchTimeout > 0 {
		fetchTimer := time.AfterFunc(c.cfg.InitialFetchTimeout, func() {
			c.stateMu.Lock()
			defer c.stateMu.Unlock()
			if c.readyLocked() {
				return
			}
			c.fetchTimedOut = true
			log.Printf("ads: initial fetch incomplete after %s; required types still missing, retrying",
				c.cfg.InitialFetchTimeout)
		})
		defer fetchTimer.Stop()
	}

	backoff := c.cfg.BackoffBase
	for {
		hadTraffic, streamErr := c.runStream(ctx, conn)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if hadTraffic {
			backoff = c.cfg.BackoffBase
		}

		// Reconnect rule: keep versions, drop nonces. A nonce from the
		// dead stream must never reach the new one.
		c.stateMu.Lock()
		for _, st := range c.states {
			st.latestNonce = ""
		}
		c.stateMu.Unlock()
		wait := jitter(backoff)
		c.metrics.incReconnect()
		log.Printf("ads: stream error: %v; reconnecting in %s", streamErr, wait)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
		if backoff < c.cfg.BackoffMax {
			backoff *= 2
			if backoff > c.cfg.BackoffMax {
				backoff = c.cfg.BackoffMax
			}
		}
	}
}

// runStream drives one gRPC stream to its end. Layout per plan §5: one
// receiver goroutine, one coordinator loop that is also the only sender.
// It reports whether at least one response was processed on the stream so the
// caller can reset reconnect backoff after a healthy session.
func (c *Client) runStream(ctx context.Context, conn *grpc.ClientConn) (bool, error) {
	// The stream gets its own cancelable context: abandoning an attempt
	// must tear the RPC down, or the server keeps a live handler (and its
	// writer) competing for pushes with the next stream. Without this,
	// every reconnect leaks one handler on the management server.
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	stream, err := discoveryv3.NewAggregatedDiscoveryServiceClient(conn).StreamAggregatedResources(streamCtx)
	if err != nil {
		return false, err
	}
	c.metrics.setConnected(1)
	defer c.metrics.setConnected(0)

	inbox := make(chan *discoveryv3.DiscoveryResponse, c.cfg.InboxSize)
	errCh := make(chan error, 1)

	// Receiver: the only goroutine calling Recv, and it never decodes.
	go func() {
		for {
			resp, err := stream.Recv()
			if err != nil {
				errCh <- err
				return
			}
			select {
			case inbox <- resp:
			case <-streamCtx.Done():
				return
			default:
				// The coordinator is stalled. Drop the stream and
				// reconnect instead of silently skipping a config
				// response; skipping is how an active snapshot starts
				// lying about what the server knows.
				c.metrics.incInboxOverflow()
				errCh <- errors.New("ads: response inbox overflow")
				return
			}
		}
	}()

	// Initial subscriptions: version_info carries the last ACKed version
	// (empty on the very first connect), response_nonce stays empty.
	for _, st := range c.states {
		if err := c.sendRequest(stream, st, st.ackVersion, ""); err != nil {
			return false, err
		}
	}

	hadTraffic := false
	for {
		// Prioritize teardown once the context is canceled or the receiver
		// has exited (stream error or inbox overflow), rather than letting
		// Go's pseudo-random select drain queued inbox items on a doomed stream.
		select {
		case <-streamCtx.Done():
			return hadTraffic, streamCtx.Err()
		case err := <-errCh:
			return hadTraffic, err
		default:
		}
		select {
		case <-streamCtx.Done():
			return hadTraffic, streamCtx.Err()
		case err := <-errCh:
			return hadTraffic, err
		case req := <-c.ctrl:
			if err := c.handleSetNames(stream, req); err != nil {
				return hadTraffic, err
			}
		case resp := <-inbox:
			hadTraffic = true
			if err := c.handleResponse(stream, resp); err != nil {
				return hadTraffic, err
			}
		}
	}
}

// handleResponse runs the three iron rules for one response.
func (c *Client) handleResponse(stream adsStream, resp *discoveryv3.DiscoveryResponse) error {
	typeURL := xds.TypeURL(resp.GetTypeUrl())
	st, ok := c.byType[typeURL]
	if !ok {
		// Unsolicited type: not a stream error, and never ACKed.
		c.metrics.incUnsolicited()
		return nil
	}
	c.stateMu.Lock()
	st.latestNonce = resp.GetNonce()
	c.stateMu.Unlock()

	resources, err := c.decodeResources(typeURL, resp.GetResources())
	if err != nil {
		return c.sendNACK(stream, st, err)
	}
	if err := c.cfg.Applier.Apply(typeURL, resp.GetVersionInfo(), resources); err != nil {
		c.metrics.incApplyFailure(typeURL)
		return c.sendNACK(stream, st, err)
	}

	// Rule 1: ACK only after the set has been applied.
	c.stateMu.Lock()
	st.ackVersion = resp.GetVersionInfo()
	st.firstACK = true
	st.appliedAt = time.Now()
	c.stateMu.Unlock()
	c.metrics.incACK(typeURL)
	return c.sendRequest(stream, st, st.ackVersion, st.latestNonce)
}

// handleSetNames applies a subscription change on the current stream. The
// request carries the current ACK version and no nonce: a subscription
// change is not an ACK, and a nonce only ever refers to one response.
func (c *Client) handleSetNames(stream adsStream, req setNamesRequest) error {
	st, ok := c.byType[req.typeURL]
	if !ok {
		return nil // byType is immutable; SetResourceNames already validated
	}
	c.stateMu.Lock()
	st.spec.Names = req.names
	c.stateMu.Unlock()
	return c.sendRequest(stream, st, st.ackVersion, "")
}

// SetResourceNames changes the resource_names of one subscription. It is
// safe to call from any goroutine; the request is emitted by the Run loop,
// which owns the stream. Until a stream is up the request waits in the
// control queue and lands on the next one.
func (c *Client) SetResourceNames(typeURL xds.TypeURL, names []string) error {
	if _, ok := c.byType[typeURL]; !ok {
		return fmt.Errorf("ads: no subscription for %q", typeURL)
	}
	select {
	case c.ctrl <- setNamesRequest{typeURL: typeURL, names: names}:
		return nil
	default:
		return errors.New("ads: SetResourceNames queue is full")
	}
}

// Ready reports whether every Required subscription has applied its first
// response and none is warming. It is the input the admin /ready wiring
// consumes in a later M1 stage.
func (c *Client) Ready() bool {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	return c.readyLocked()
}

// SetWarming updates the warming state for a subscribed type URL. The
// coordinator calls this when a syntactically valid resource set is staged
// waiting on cross-resource dependencies.
func (c *Client) SetWarming(typeURL xds.TypeURL, warming bool) {
	c.stateMu.Lock()
	if st, ok := c.byType[typeURL]; ok {
		st.warming = warming
	}
	c.stateMu.Unlock()
	c.metrics.setWarming(typeURL, warming)
}

func (c *Client) readyLocked() bool {
	for _, st := range c.states {
		if !st.spec.Required {
			continue
		}
		if !st.firstACK || st.warming {
			return false
		}
	}
	return true
}

// FetchTimedOut reports whether the initial fetch deadline passed without
// every required type having applied its first response. It stays set once
// raised: a historical marker for admin output, while Ready() reflects the
// current state. The client keeps retrying either way.
func (c *Client) FetchTimedOut() bool {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	return c.fetchTimedOut
}

// SubStateSnapshot is the admin-facing view of one subscription.
type SubStateSnapshot struct {
	TypeURL     xds.TypeURL
	Names       []string
	ACKVersion  string
	LatestNonce string
	Warming     bool
	LastNACK    string
	FirstACK    bool
	AppliedAt   time.Time
}

// StateSnapshot returns per-subscription state in Config.Subs order.
// Versions and nonces are opaque strings: they belong on the admin page,
// never on a gauge.
func (c *Client) StateSnapshot() []SubStateSnapshot {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	out := make([]SubStateSnapshot, 0, len(c.states))
	for _, st := range c.states {
		out = append(out, SubStateSnapshot{
			TypeURL:     st.spec.TypeURL,
			Names:       append([]string(nil), st.spec.Names...),
			ACKVersion:  st.ackVersion,
			LatestNonce: st.latestNonce,
			Warming:     st.warming,
			LastNACK:    st.lastNACK,
			FirstACK:    st.firstACK,
			AppliedAt:   st.appliedAt,
		})
	}
	return out
}

// decodeResources turns the wire Anys into Resources: type check, decode
// via the factory, name extraction, duplicate detection. These are
// protocol-level checks; references and semantics stay in the Applier.
func (c *Client) decodeResources(typeURL xds.TypeURL, anys []*anypb.Any) ([]Resource, error) {
	out := make([]Resource, 0, len(anys))
	seen := make(map[string]struct{}, len(anys))
	for i, raw := range anys {
		if raw.GetTypeUrl() != string(typeURL) {
			return nil, fmt.Errorf("resource %d: Any type URL %q does not match response type URL %q",
				i, raw.GetTypeUrl(), typeURL)
		}
		msg := c.cfg.Factory(typeURL)
		if msg == nil {
			return nil, fmt.Errorf("no message factory registered for %q", typeURL)
		}
		if err := anypb.UnmarshalTo(raw, msg, proto.UnmarshalOptions{}); err != nil {
			return nil, fmt.Errorf("resource %d: decode: %v", i, err)
		}
		name, err := resourceName(msg)
		if err != nil {
			return nil, fmt.Errorf("resource %d: %v", i, err)
		}
		if name == "" {
			return nil, fmt.Errorf("resource %d: empty resource name", i)
		}
		if _, dup := seen[name]; dup {
			return nil, fmt.Errorf("duplicate resource name %q", name)
		}
		seen[name] = struct{}{}
		out = append(out, Resource{Name: name, Raw: raw, Message: msg})
	}
	return out, nil
}

// resourceName reads the xDS resource identifier field ("name", or
// "cluster_name" for ClusterLoadAssignment).
func resourceName(msg proto.Message) (string, error) {
	fields := msg.ProtoReflect().Descriptor().Fields()
	field := fields.ByName("name")
	if field == nil {
		field = fields.ByName("cluster_name")
	}
	if field == nil {
		return "", fmt.Errorf("message %s has no name field",
			msg.ProtoReflect().Descriptor().FullName())
	}
	if field.Kind() != protoreflect.StringKind {
		return "", fmt.Errorf("message %s: %s field is %s, want string",
			msg.ProtoReflect().Descriptor().FullName(), field.Name(), field.Kind())
	}
	return msg.ProtoReflect().Get(field).String(), nil
}

// sendRequest is the single-sender path: only the Run loop goroutine may
// call it, on the stream it owns.
func (c *Client) sendRequest(stream adsStream, st *subState, version, nonce string) error {
	return stream.Send(&discoveryv3.DiscoveryRequest{
		Node:          c.cfg.Node,
		TypeUrl:       string(st.spec.TypeURL),
		ResourceNames: st.spec.Names,
		VersionInfo:   version,
		ResponseNonce: nonce,
	})
}

// nackMessageLimit bounds error_detail: NACK reasons end up on control
// plane status pages and in logs, so they stay short and single-line.
const nackMessageLimit = 200

// sanitizeNACK makes a NACK reason safe to leave the process: single line,
// bounded length. It never inspects content because no client-side error
// carries raw payloads; Applier implementations get the same contract via
// the Applier doc.
func sanitizeNACK(err error) string {
	msg := strings.ReplaceAll(err.Error(), "\n", " ")
	msg = strings.TrimSpace(msg)
	if len(msg) > nackMessageLimit {
		msg = msg[:nackMessageLimit]
	}
	return msg
}

// sendNACK reports the LAST ACKED version (rule 2: never the rejected
// version) and points at the rejected response via its nonce. The cause is
// sanitized: it must not carry secrets or raw config payloads.
func (c *Client) sendNACK(stream adsStream, st *subState, cause error) error {
	reason := sanitizeNACK(cause)
	c.metrics.incNACK(st.spec.TypeURL)
	c.stateMu.Lock()
	st.lastNACK = reason
	c.stateMu.Unlock()
	return stream.Send(&discoveryv3.DiscoveryRequest{
		Node:          c.cfg.Node,
		TypeUrl:       string(st.spec.TypeURL),
		ResourceNames: st.spec.Names,
		VersionInfo:   st.ackVersion,
		ResponseNonce: st.latestNonce,
		ErrorDetail: &statuspb.Status{
			Code:    int32(codes.InvalidArgument),
			Message: reason,
		},
	})
}

// jitter spreads reconnect attempts by ±20% so a fleet of data planes does
// not stampede the management server.
func jitter(d time.Duration) time.Duration {
	spread := d / 5
	if spread <= 0 {
		return d
	}
	return d - spread/2 + time.Duration(rand.Int64N(int64(spread)))
}
