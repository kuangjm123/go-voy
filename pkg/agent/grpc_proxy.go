package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type rawFrame struct {
	payload []byte
}

type rawCodec struct{}

func (rawCodec) Marshal(v any) ([]byte, error) {
	f, ok := v.(*rawFrame)
	if !ok {
		return nil, fmt.Errorf("rawCodec: unexpected type %T", v)
	}
	return f.payload, nil
}

func (rawCodec) Unmarshal(data []byte, v any) error {
	f, ok := v.(*rawFrame)
	if !ok {
		return fmt.Errorf("rawCodec: unexpected type %T", v)
	}
	f.payload = append([]byte(nil), data...)
	return nil
}

func (rawCodec) Name() string {
	return "proto"
}

var _ encoding.Codec = rawCodec{}

// GRPCProxy is a generic transparent gRPC proxy that terminates local
// plaintext gRPC requests (e.g. UsageIngest :18011, BillingIngest :18012) and
// forwards them to the control plane over a dynamically rotated SPIFFE mTLS
// connection.
type GRPCProxy struct {
	name          string
	listenNetwork string
	listenAddr    string
	upstreamAddr  string
	serverName    string
	certs         *CertProvider
	dialOpts      []grpc.DialOption

	srv *grpc.Server
	ln  net.Listener

	mu     sync.Mutex
	upConn *grpc.ClientConn

	requestsTotal atomic.Uint64
	errorsTotal   atomic.Uint64
}

// NewGRPCProxy creates a local generic gRPC transparent proxy. listenTarget may
// be "unix:///path" or "host:port".
func NewGRPCProxy(name, listenTarget, upstreamAddr, serverName string, certs *CertProvider, dialOpts ...grpc.DialOption) *GRPCProxy {
	network, addr := parseListenTarget(listenTarget)
	return &GRPCProxy{
		name:          name,
		listenNetwork: network,
		listenAddr:    addr,
		upstreamAddr:  upstreamAddr,
		serverName:    serverName,
		certs:         certs,
		dialOpts:      dialOpts,
	}
}

// Start binds the local listener and starts serving generic gRPC requests.
func (p *GRPCProxy) Start() (string, error) {
	ln, err := net.Listen(p.listenNetwork, p.listenAddr)
	if err != nil {
		return "", err
	}
	p.ln = ln
	p.srv = grpc.NewServer(
		grpc.ForceServerCodec(rawCodec{}),
		grpc.UnknownServiceHandler(p.handleStream),
	)
	go func() {
		if err := p.srv.Serve(ln); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			log.Printf("govoy-agent: %s proxy serve error: %v", p.name, err)
		}
	}()
	if p.listenNetwork == "unix" {
		return "unix://" + ln.Addr().String(), nil
	}
	return ln.Addr().String(), nil
}

// Stop gracefully stops the local proxy and closes its upstream connection.
func (p *GRPCProxy) Stop() {
	if p.srv != nil {
		p.srv.GracefulStop()
	}
	p.mu.Lock()
	if p.upConn != nil {
		_ = p.upConn.Close()
		p.upConn = nil
	}
	p.mu.Unlock()
}

func (p *GRPCProxy) getUpstreamConn() (*grpc.ClientConn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.upConn != nil {
		return p.upConn, nil
	}
	creds := credentials.NewTLS(p.certs.ClientTLSConfig(p.serverName))
	dialOpts := append([]grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(rawCodec{})),
	}, p.dialOpts...)
	conn, err := grpc.NewClient(p.upstreamAddr, dialOpts...)
	if err != nil {
		return nil, err
	}
	p.upConn = conn
	return conn, nil
}

func (p *GRPCProxy) handleStream(_ any, down grpc.ServerStream) error {
	p.requestsTotal.Add(1)

	fullMethod, ok := grpc.MethodFromServerStream(down)
	if !ok || fullMethod == "" {
		p.errorsTotal.Add(1)
		return status.Error(codes.Internal, "missing gRPC method in server stream")
	}

	conn, err := p.getUpstreamConn()
	if err != nil {
		p.errorsTotal.Add(1)
		return status.Errorf(codes.Unavailable, "dial upstream %s: %v", p.upstreamAddr, err)
	}

	outCtx, cancel := context.WithCancel(down.Context())
	defer cancel()
	if md, ok := metadata.FromIncomingContext(down.Context()); ok {
		outCtx = metadata.NewOutgoingContext(outCtx, md.Copy())
	}

	up, err := conn.NewStream(outCtx, &grpc.StreamDesc{
		ServerStreams: true,
		ClientStreams: true,
	}, fullMethod)
	if err != nil {
		p.errorsTotal.Add(1)
		return err
	}

	s2cErr := make(chan error, 1)
	go func() {
		for {
			f := &rawFrame{}
			if err := down.RecvMsg(f); err != nil {
				if errors.Is(err, io.EOF) {
					_ = up.CloseSend()
					s2cErr <- nil
					return
				}
				s2cErr <- err
				return
			}
			if err := up.SendMsg(f); err != nil {
				s2cErr <- err
				return
			}
		}
	}()

	var hdrSent bool
	var upErr error
	for {
		f := &rawFrame{}
		err := up.RecvMsg(f)
		if !hdrSent {
			if hdr, hErr := up.Header(); hErr == nil && len(hdr) > 0 {
				_ = down.SetHeader(hdr)
			}
			hdrSent = true
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				upErr = err
			}
			break
		}
		if err := down.SendMsg(f); err != nil {
			upErr = err
			break
		}
	}

	down.SetTrailer(up.Trailer())
	if upErr != nil {
		cancel()
		p.errorsTotal.Add(1)
		return upErr
	}
	if err := <-s2cErr; err != nil {
		p.errorsTotal.Add(1)
		return err
	}
	return nil
}
