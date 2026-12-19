package agent

import (
	"context"
	"errors"
	"io"
	"log"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	discoveryv3 "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// XDSProxy terminates govoy's local plaintext ADS stream and forwards it to
// the control plane over a dynamically rotated mTLS gRPC connection.
type XDSProxy struct {
	discoveryv3.UnimplementedAggregatedDiscoveryServiceServer

	listenNetwork string
	listenAddr    string
	upstreamAddr  string
	serverName    string
	certs         *CertProvider
	dialOpts      []grpc.DialOption

	srv *grpc.Server
	ln  net.Listener

	activeStreams      atomic.Int64
	upstreamReconnects atomic.Uint64
}

// NewXDSProxy creates a local ADS proxy. listenTarget may be "unix:///path" or "host:port".
func NewXDSProxy(listenTarget, upstreamAddr, serverName string, certs *CertProvider, dialOpts ...grpc.DialOption) *XDSProxy {
	network, addr := parseListenTarget(listenTarget)
	return &XDSProxy{
		listenNetwork: network,
		listenAddr:    addr,
		upstreamAddr:  upstreamAddr,
		serverName:    serverName,
		certs:         certs,
		dialOpts:      dialOpts,
	}
}

func parseListenTarget(target string) (string, string) {
	if strings.HasPrefix(target, "unix://") {
		return "unix", strings.TrimPrefix(target, "unix://")
	}
	return "tcp", target
}

// Start binds the local listener and starts serving ADS.
func (p *XDSProxy) Start() (string, error) {
	ln, err := net.Listen(p.listenNetwork, p.listenAddr)
	if err != nil {
		return "", err
	}
	p.ln = ln
	p.srv = grpc.NewServer()
	discoveryv3.RegisterAggregatedDiscoveryServiceServer(p.srv, p)
	go func() {
		if err := p.srv.Serve(ln); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			log.Printf("govoy-agent: xds proxy serve error: %v", err)
		}
	}()
	if p.listenNetwork == "unix" {
		return "unix://" + ln.Addr().String(), nil
	}
	return ln.Addr().String(), nil
}

// Stop gracefully stops the local xDS proxy.
func (p *XDSProxy) Stop() {
	if p.srv != nil {
		p.srv.GracefulStop()
	}
}

// StreamAggregatedResources proxies ADS bidirectionally with transparent
// upstream mTLS reconnection and request replay.
func (p *XDSProxy) StreamAggregatedResources(down discoveryv3.AggregatedDiscoveryService_StreamAggregatedResourcesServer) error {
	p.activeStreams.Add(1)
	defer p.activeStreams.Add(-1)

	ctx := down.Context()
	downReqCh := make(chan *discoveryv3.DiscoveryRequest, 32)
	downErrCh := make(chan error, 1)

	go func() {
		for {
			req, err := down.Recv()
			if err != nil {
				downErrCh <- err
				return
			}
			select {
			case downReqCh <- req:
			case <-ctx.Done():
				return
			}
		}
	}()

	var (
		mu         sync.Mutex
		latestReqs = make(map[string]*discoveryv3.DiscoveryRequest)
	)

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := p.runUpstreamSession(ctx, down, downReqCh, downErrCh, &mu, latestReqs)
		if err == nil || errors.Is(err, io.EOF) || ctx.Err() != nil {
			return nil
		}
		p.upstreamReconnects.Add(1)
		log.Printf("govoy-agent: upstream xDS stream ended (%v); reconnecting in 1s", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func (p *XDSProxy) runUpstreamSession(
	ctx context.Context,
	down discoveryv3.AggregatedDiscoveryService_StreamAggregatedResourcesServer,
	downReqCh <-chan *discoveryv3.DiscoveryRequest,
	downErrCh <-chan error,
	mu *sync.Mutex,
	latestReqs map[string]*discoveryv3.DiscoveryRequest,
) error {
	creds := credentials.NewTLS(p.certs.ClientTLSConfig(p.serverName))
	dialOpts := append([]grpc.DialOption{grpc.WithTransportCredentials(creds)}, p.dialOpts...)
	conn, err := grpc.NewClient(p.upstreamAddr, dialOpts...)
	if err != nil {
		return err
	}
	defer conn.Close()

	upCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	up, err := discoveryv3.NewAggregatedDiscoveryServiceClient(conn).StreamAggregatedResources(upCtx)
	if err != nil {
		return err
	}

	// Replay cached subscriptions from govoy on reconnect with cleared ResponseNonce.
	mu.Lock()
	for _, cached := range latestReqs {
		replay := &discoveryv3.DiscoveryRequest{
			VersionInfo:   cached.GetVersionInfo(),
			Node:          cached.GetNode(),
			ResourceNames: append([]string(nil), cached.GetResourceNames()...),
			TypeUrl:       cached.GetTypeUrl(),
		}
		if err := up.Send(replay); err != nil {
			mu.Unlock()
			return err
		}
	}
	mu.Unlock()

	upRespCh := make(chan *discoveryv3.DiscoveryResponse, 32)
	upErrCh := make(chan error, 1)
	go func() {
		for {
			resp, err := up.Recv()
			if err != nil {
				upErrCh <- err
				return
			}
			select {
			case upRespCh <- resp:
			case <-upCtx.Done():
				return
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-downErrCh:
			if err == io.EOF {
				return io.EOF
			}
			return err
		case err := <-upErrCh:
			return err
		case req := <-downReqCh:
			if req.GetTypeUrl() != "" {
				mu.Lock()
				latestReqs[req.GetTypeUrl()] = req
				mu.Unlock()
			}
			if err := up.Send(req); err != nil {
				return err
			}
		case resp := <-upRespCh:
			if err := down.Send(resp); err != nil {
				return err
			}
		}
	}
}
