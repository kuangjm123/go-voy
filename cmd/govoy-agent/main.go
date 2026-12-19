// Command govoy-agent runs the Higress pilot-agent equivalent for go-voy.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"go-voy/pkg/agent"
)

func main() {
	baseBoot := flag.String("base-bootstrap", os.Getenv("AIGW_BASE_BOOTSTRAP"), "optional base bootstrap YAML path")
	govoyBin := flag.String("govoy-bin", envOr("AIGW_GOVOY_BIN", "govoy"), "path to govoy binary")
	flag.Parse()

	nodeID := envOr("AIGW_NODE_ID", envOr("POD_NAME", "govoy-gateway"))
	nodeCluster := envOr("AIGW_NODE_CLUSTER", "ai-gateway-prod")
	ns := envOr("POD_NAMESPACE", "aigw-system")
	sa := envOr("POD_SERVICE_ACCOUNT", "aigw-gateway")
	trustDomain := envOr("AIGW_TRUST_DOMAIN", "cluster.local")

	spiffeID := os.Getenv("AIGW_SPIFFE_ID")
	if spiffeID == "" {
		spiffeID = fmt.Sprintf("spiffe://%s/ns/%s/sa/%s", trustDomain, ns, sa)
	}

	cpHost := strings.TrimSpace(os.Getenv("AIGW_CONTROL_PLANE_HOST"))
	adsAddr := os.Getenv("AIGW_ADS_ADDRESS")
	if adsAddr == "" && cpHost != "" {
		adsAddr = net.JoinHostPort(cpHost, envOr("AIGW_CONTROL_PLANE_PORT", "18010"))
	}
	caAddr := os.Getenv("AIGW_CA_ADDRESS")
	if caAddr == "" && cpHost != "" {
		caAddr = net.JoinHostPort(cpHost, envOr("AIGW_CA_PORT", "18013"))
	}
	usageAddr := os.Getenv("AIGW_USAGE_GRPC_ADDRESS")
	if usageAddr == "" && cpHost != "" {
		usageAddr = net.JoinHostPort(cpHost, envOr("AIGW_USAGE_PORT", "18011"))
	}
	billingAddr := os.Getenv("AIGW_BILLING_GRPC_ADDRESS")
	if billingAddr == "" && cpHost != "" {
		billingAddr = net.JoinHostPort(cpHost, envOr("AIGW_BILLING_PORT", "18012"))
	}

	drainGrace := 5 * time.Second
	if raw := os.Getenv("AIGW_DRAIN_GRACE_PERIOD"); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			drainGrace = d
		}
	}

	ag, err := agent.New(agent.Options{
		Cert: agent.CertOptions{
			CAAddress:  caAddr,
			RootCAFile: envOr("AIGW_ROOT_CA_FILE", "/var/run/secrets/aigw/ca-root-cert/root-cert.pem"),
			TokenFile:  os.Getenv("AIGW_TOKEN_FILE"),
			JoinToken:  os.Getenv("AIGW_JOIN_TOKEN"),
			NodeID:     nodeID,
			SPIFFEID:   spiffeID,
		},
		UpstreamADSAddr:     adsAddr,
		UpstreamUsageAddr:   usageAddr,
		UpstreamBillingAddr: billingAddr,
		ProbeAddress:        envOr("AIGW_PROBE_ADDRESS", "0.0.0.0:15021"),
		MetricsAddress:      envOr("AIGW_METRICS_ADDRESS", "0.0.0.0:15020"),
		GovoyBinary:         *govoyBin,
		GovoyAdminAddress:   envOr("AIGW_ADMIN_ADDRESS", "127.0.0.1:9901"),
		RuntimeDir:          os.Getenv("AIGW_RUNTIME_DIR"),
		DrainGracePeriod:    drainGrace,
		Bootstrap: agent.BootstrapOptions{
			BaseBootstrapPath: *baseBoot,
			NodeID:            nodeID,
			NodeCluster:       nodeCluster,
			RedisAddress:      os.Getenv("AIGW_REDIS_ADDRESS"),
		},
	})
	if err != nil {
		log.Fatalf("govoy-agent init: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := ag.Run(ctx); err != nil && ctx.Err() == nil {
		log.Fatalf("govoy-agent exited: %v", err)
	}
}

func envOr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}
