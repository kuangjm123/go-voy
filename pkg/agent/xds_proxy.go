package agent

import (
	"context"
	"errors"
	"io"
	"log"
	"net"
	"strings"
	"sync/atomic"
	"time"

	discoveryv3 "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
)

const xdsProxyMaxMsgSize = 128 * 1024 * 1024

// XDSProxy terminates govoy's local plaintext Delta ADS stream and forwards it
// to the control plane over a dynamically rotated mTLS gRPC connection.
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

// NewXDSProxy creates a local Delta ADS proxy. listenTarget may be "unix:///path" or "host:port".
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

// Start binds the local listener and starts serving Delta ADS.
func (p *XDSProxy) Start() (string, error) {
	ln, err := net.Listen(p.listenNetwork, p.listenAddr)
	if err != nil {
		return "", err
	}
	p.ln = ln
	p.srv = grpc.NewServer(
		grpc.MaxRecvMsgSize(xdsProxyMaxMsgSize),
		grpc.MaxSendMsgSize(xdsProxyMaxMsgSize),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    30 * time.Second,
			Timeout: 10 * time.Second,
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             15 * time.Second,
			PermitWithoutStream: true,
		}),
	)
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

// StreamAggregatedResources is deprecated; govoy uses DeltaAggregatedResources.
func (p *XDSProxy) StreamAggregatedResources(_ discoveryv3.AggregatedDiscoveryService_StreamAggregatedResourcesServer) error {
	return status.Error(codes.Unimplemented, "SotW ADS is deprecated; use DeltaAggregatedResources")
}

// DeltaAggregatedResources proxies Delta ADS bidirectionally to the upstream
// control plane over dynamically rotated mTLS. When the upstream stream closes,
// the downstream stream ends cleanly so govoy's Delta client reconnects with
// its authoritative initial_resource_versions.
func (p *XDSProxy) DeltaAggregatedResources(down discoveryv3.AggregatedDiscoveryService_DeltaAggregatedResourcesServer) error {
	p.activeStreams.Add(1)
	defer p.activeStreams.Add(-1)

	ctx := down.Context()
	creds := credentials.NewTLS(p.certs.ClientTLSConfig(p.serverName))
	dialOpts := append([]grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(xdsProxyMaxMsgSize),
			grpc.MaxCallSendMsgSize(xdsProxyMaxMsgSize),
		),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                30 * time.Second,
			Timeout:             10 * time.Second,
			PermitWithoutStream: true,
		}),
	}, p.dialOpts...)

	conn, err := grpc.NewClient(p.upstreamAddr, dialOpts...)
	if err != nil {
		return err
	}
	defer conn.Close()

	upCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	up, err := discoveryv3.NewAggregatedDiscoveryServiceClient(conn).DeltaAggregatedResources(upCtx)
	if err != nil {
		p.upstreamReconnects.Add(1)
		return err
	}

	downReqCh := make(chan *discoveryv3.DeltaDiscoveryRequest, 32)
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
			case <-upCtx.Done():
				return
			}
		}
	}()

	upRespCh := make(chan *discoveryv3.DeltaDiscoveryResponse, 32)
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
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		case err := <-upErrCh:
			p.upstreamReconnects.Add(1)
			if errors.Is(err, io.EOF) {
				return status.Error(codes.Canceled, "upstream delta xds stream closed")
			}
			return err
		case req := <-downReqCh:
			if err := up.Send(req); err != nil {
				p.upstreamReconnects.Add(1)
				return err
			}
		case resp := <-upRespCh:
			if err := down.Send(resp); err != nil {
				return err
			}
		}
	}
}
