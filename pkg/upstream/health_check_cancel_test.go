package upstream

import (
	"net"
	"testing"
	"time"

	"go-voy/pkg/config"
	"go-voy/pkg/stats"
)

func TestHealthCheckerStopCancelsInFlightProbeImmediately(t *testing.T) {
	// Accept TCP connections but never respond to HTTP health check requests.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			// Hold connection open without responding until listener/test ends.
			go func(c net.Conn) {
				defer c.Close()
				buf := make([]byte, 256)
				_, _ = c.Read(buf)
				time.Sleep(15 * time.Second)
			}(conn)
		}
	}()

	host, portStr, _ := net.SplitHostPort(ln.Addr().String())
	var port uint32
	for _, ch := range portStr {
		port = port*10 + uint32(ch-'0')
	}

	reg := stats.NewRegistry()
	c, err := NewCluster(config.Cluster{
		Name: "hc-cancel-test",
		Type: "STATIC",
		HealthChecks: []config.HealthCheck{{
			Timeout:            config.Duration(10 * time.Second),
			Interval:           config.Duration(10 * time.Second),
			UnhealthyThreshold: 1,
			HealthyThreshold:   1,
			HTTPHealthCheck:    &config.HTTPHealthCheck{Path: "/healthz"},
		}},
		LoadAssignment: config.LoadAssignment{
			ClusterName: "hc-cancel-test",
			Endpoints: []config.LocalityEndpoints{{
				LBEndpoints: []config.LBEndpoint{{
					Endpoint: config.Endpoint{
						Address: config.Address{
							SocketAddress: config.SocketAddress{Address: host, PortValue: port},
						},
					},
					Weight: 1,
				}},
			}},
		},
	}, reg.Scope(""))
	if err != nil {
		t.Fatal(err)
	}

	// Give the initial health check probe a moment to enter client.Do().
	time.Sleep(100 * time.Millisecond)

	start := time.Now()
	c.Close()
	elapsed := time.Since(start)
	if elapsed > 2*time.Second {
		t.Fatalf("expected health checker stop to cancel in-flight 10s probe immediately, took %s", elapsed)
	}
}
