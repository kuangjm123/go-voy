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
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/stats"
	"go-voy/pkg/xds"
)

type deltaStream = discoveryv3.AggregatedDiscoveryService_DeltaAggregatedResourcesClient

// Client is a pure Delta ADS client for xds.ResourceType. One instance owns
// one management server connection and one stream at a time.
type Client struct {
	cfg     Config
	metrics *clientMetrics

	stateMu        sync.RWMutex
	knownResources map[string]string // resource key -> xxHash64 version
	knownPeak      int
	systemVersion  string
	latestNonce    string
	firstACK       bool
	lastNACK       string
	appliedAt      time.Time
	fetchTimedOut  bool
}

// New validates cfg and constructs the Delta ADS Client.
func New(cfg Config, registry *stats.Registry) (*Client, error) {
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &Client{
		cfg:            cfg,
		metrics:        newClientMetrics(registry),
		knownResources: make(map[string]string),
	}, nil
}

// Run connects to the management server and keeps the Delta ADS stream alive
// until ctx is canceled. Existing local state is never cleared on reconnect.
func (c *Client) Run(ctx context.Context) error {
	creds := c.cfg.Creds
	if creds == nil {
		creds = insecure.NewCredentials()
	}
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(c.cfg.MaxRecvMsgSize)),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                30 * time.Second,
			Timeout:             10 * time.Second,
			PermitWithoutStream: true,
		}),
	}
	opts = append(opts, c.cfg.DialOptions...)

	conn, err := grpc.NewClient(c.cfg.Address, opts...)
	if err != nil {
		return fmt.Errorf("ads: dial %s: %w", c.cfg.Address, err)
	}
	defer conn.Close()

	if c.cfg.InitialFetchTimeout > 0 {
		fetchTimer := time.AfterFunc(c.cfg.InitialFetchTimeout, func() {
			c.stateMu.Lock()
			defer c.stateMu.Unlock()
			if c.firstACK {
				return
			}
			c.fetchTimedOut = true
			log.Printf("ads: initial delta sync incomplete after %s; retrying", c.cfg.InitialFetchTimeout)
		})
		defer fetchTimer.Stop()
	}

	backoff := c.cfg.BackoffBase
	for {
		hadTraffic, streamErr := c.runStream(ctx, conn)
		if ctx.Err() != nil {
			return ctx.Err()
		}

		// Reconnect rule: keep knownResources for initial_resource_versions,
		// drop latestNonce (stream-local).
		c.stateMu.Lock()
		c.latestNonce = ""
		c.stateMu.Unlock()

		if hadTraffic || isFastReconnectError(streamErr) {
			backoff = c.cfg.BackoffBase
		}
		wait := jitter(backoff)
		c.metrics.incReconnect()
		log.Printf("ads: delta stream ended: %v; reconnecting in %s", streamErr, wait)

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}

		if !isFastReconnectError(streamErr) && backoff < c.cfg.BackoffMax {
			backoff *= 2
			if backoff > c.cfg.BackoffMax {
				backoff = c.cfg.BackoffMax
			}
		}
	}
}

func isFastReconnectError(err error) bool {
	if err == nil {
		return false
	}
	switch status.Code(err) {
	case codes.Canceled, codes.DeadlineExceeded:
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "transport is closing") ||
		strings.Contains(msg, "received prior goaway") ||
		strings.Contains(msg, "goaway")
}

func (c *Client) runStream(ctx context.Context, conn *grpc.ClientConn) (bool, error) {
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	stream, err := discoveryv3.NewAggregatedDiscoveryServiceClient(conn).
		DeltaAggregatedResources(streamCtx, grpc.MaxCallRecvMsgSize(c.cfg.MaxRecvMsgSize))
	if err != nil {
		return false, err
	}
	c.metrics.setConnected(1)
	defer c.metrics.setConnected(0)

	inbox := make(chan *discoveryv3.DeltaDiscoveryResponse, c.cfg.InboxSize)
	errCh := make(chan error, 1)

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
				c.metrics.incInboxOverflow()
				errCh <- errors.New("ads: response inbox overflow")
				return
			}
		}
	}()

	// Initial connect / reconnect request: send Node + wildcard subscribe "*"
	// + initial_resource_versions (only names & xxHash64 versions, no bodies).
	c.stateMu.RLock()
	initVers := make(map[string]string, len(c.knownResources))
	for k, v := range c.knownResources {
		initVers[k] = v
	}
	c.stateMu.RUnlock()

	if err := stream.Send(&discoveryv3.DeltaDiscoveryRequest{
		Node:                    c.cfg.Node,
		TypeUrl:                 string(xds.ResourceType),
		ResourceNamesSubscribe:  []string{"*"},
		InitialResourceVersions: initVers,
	}); err != nil {
		return false, err
	}

	hadTraffic := false
	for {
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
		case resp := <-inbox:
			hadTraffic = true
			if err := c.handleResponse(stream, resp); err != nil {
				return hadTraffic, err
			}
		}
	}
}

func (c *Client) handleResponse(stream deltaStream, resp *discoveryv3.DeltaDiscoveryResponse) error {
	if resp.GetTypeUrl() != string(xds.ResourceType) {
		c.metrics.incUnsolicited()
		return nil
	}

	nonce := resp.GetNonce()
	decoded, diags := decodeDeltaResources(resp.GetResources())
	applyDiags := c.cfg.Applier.ApplyDelta(resp.GetSystemVersionInfo(), decoded, resp.GetRemovedResources())
	diags = append(diags, applyDiags...)

	rejectedKeys := make(map[string]struct{})
	hasErrors := false
	hasWarns := false
	for _, d := range diags {
		if d.Error != "" {
			hasErrors = true
			if d.Key != "" {
				rejectedKeys[d.Key] = struct{}{}
			}
		}
		if d.Warn != "" {
			hasWarns = true
		}
	}

	// Update knownResources: delete removed keys, insert only accepted keys.
	c.stateMu.Lock()
	c.latestNonce = nonce
	for _, rm := range resp.GetRemovedResources() {
		delete(c.knownResources, rm)
	}
	for _, dr := range decoded {
		if _, rejected := rejectedKeys[dr.Name]; rejected {
			continue
		}
		c.knownResources[dr.Name] = dr.Version
	}
	if len(c.knownResources) > c.knownPeak {
		c.knownPeak = len(c.knownResources)
	}
	// Reclaim peak map memory when occupancy drops below 25% of peak (>1024).
	if c.knownPeak > 1024 && len(c.knownResources)*4 < c.knownPeak {
		shrunk := make(map[string]string, len(c.knownResources)*2)
		for k, v := range c.knownResources {
			shrunk[k] = v
		}
		c.knownResources = shrunk
		c.knownPeak = len(shrunk)
	}
	knownLen := len(c.knownResources)

	if hasErrors {
		c.lastNACK = xds.MarshalDiagnostics(diags)
	} else {
		c.systemVersion = resp.GetSystemVersionInfo()
		c.firstACK = true
		c.lastNACK = ""
		c.appliedAt = time.Now()
	}
	c.stateMu.Unlock()

	c.metrics.setKnownCount(knownLen)
	if hasWarns {
		c.metrics.incWarn()
	}

	req := &discoveryv3.DeltaDiscoveryRequest{
		TypeUrl:       string(xds.ResourceType),
		ResponseNonce: nonce,
	}
	if len(diags) > 0 {
		req.ErrorDetail = &statuspb.Status{
			Code:    int32(codes.InvalidArgument),
			Message: xds.MarshalDiagnostics(diags),
		}
	}
	if hasErrors {
		c.metrics.incNACK()
	} else {
		c.metrics.incACK()
	}
	return stream.Send(req)
}

func decodeDeltaResources(rawList []*discoveryv3.Resource) ([]DeltaResource, []xds.Diagnostic) {
	decoded := make([]DeltaResource, 0, len(rawList))
	var diags []xds.Diagnostic
	seen := make(map[string]struct{}, len(rawList))

	for i, item := range rawList {
		name := item.GetName()
		anyMsg := item.GetResource()
		if name == "" {
			diags = append(diags, xds.Diagnostic{
				Key:   fmt.Sprintf("resource[%d]", i),
				Error: "empty resource name",
			})
			continue
		}
		if _, dup := seen[name]; dup {
			diags = append(diags, xds.Diagnostic{
				Key:   name,
				Error: "duplicate resource name in delta frame",
			})
			continue
		}
		seen[name] = struct{}{}

		if anyMsg == nil {
			diags = append(diags, xds.Diagnostic{
				Key:   name,
				Error: "missing resource payload",
			})
			continue
		}
		if anyMsg.GetTypeUrl() != string(xds.ResourceType) {
			diags = append(diags, xds.Diagnostic{
				Key:   name,
				Error: fmt.Sprintf("unexpected Any type_url %q", anyMsg.GetTypeUrl()),
			})
			continue
		}
		pbRes := &aigwv1.Resource{}
		if err := proto.Unmarshal(anyMsg.GetValue(), pbRes); err != nil {
			diags = append(diags, xds.Diagnostic{
				Key:   name,
				Error: fmt.Sprintf("protobuf decode failed: %v", err),
			})
			continue
		}
		if pbRes.GetKey() != "" && pbRes.GetKey() != name {
			diags = append(diags, xds.Diagnostic{
				Key:   name,
				Error: fmt.Sprintf("resource key %q does not match wire name %q", pbRes.GetKey(), name),
			})
			continue
		}
		if pbRes.GetKey() == "" {
			pbRes.Key = name
		}
		decoded = append(decoded, DeltaResource{
			Name:     name,
			Version:  item.GetVersion(),
			Resource: pbRes,
		})
	}
	return decoded, diags
}

// Ready reports whether the initial non-error Delta frame has been applied.
func (c *Client) Ready() bool {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	return c.firstACK
}

// FetchTimedOut reports whether the initial fetch deadline expired before Ready.
func (c *Client) FetchTimedOut() bool {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	return c.fetchTimedOut
}

// StateSnapshot returns the admin-facing subscription status slice.
func (c *Client) StateSnapshot() []SubStateSnapshot {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	return []SubStateSnapshot{{
		TypeURL:            xds.ResourceType,
		SystemVersion:      c.systemVersion,
		LatestNonce:        c.latestNonce,
		KnownResourceCount: len(c.knownResources),
		LastNACK:           c.lastNACK,
		FirstACK:           c.firstACK,
		AppliedAt:          c.appliedAt,
	}}
}

// KnownResourceVersions returns a snapshot copy of known_resources (for tests/admin).
func (c *Client) KnownResourceVersions() map[string]string {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	out := make(map[string]string, len(c.knownResources))
	for k, v := range c.knownResources {
		out[k] = v
	}
	return out
}

func jitter(d time.Duration) time.Duration {
	spread := d / 5
	if spread <= 0 {
		return d
	}
	return d - spread/2 + time.Duration(rand.Int64N(int64(spread)))
}
