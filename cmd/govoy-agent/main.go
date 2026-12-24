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
	"strconv"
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
	reportingBackend := strings.ToLower(strings.TrimSpace(os.Getenv("AIGW_REPORTING_BACKEND")))
	kafkaBrokersRaw := strings.TrimSpace(os.Getenv("AIGW_KAFKA_BROKERS"))
	useKafka := reportingBackend == "kafka" ||
		(reportingBackend == "" && kafkaBrokersRaw != "" &&
			strings.TrimSpace(os.Getenv("AIGW_USAGE_GRPC_ADDRESS")) == "" &&
			strings.TrimSpace(os.Getenv("AIGW_BILLING_GRPC_ADDRESS")) == "")

	var usageAddr, billingAddr string
	if !useKafka {
		usageAddr = os.Getenv("AIGW_USAGE_GRPC_ADDRESS")
		if usageAddr == "" && cpHost != "" {
			usageAddr = net.JoinHostPort(cpHost, envOr("AIGW_USAGE_PORT", "18011"))
		}
		billingAddr = os.Getenv("AIGW_BILLING_GRPC_ADDRESS")
		if billingAddr == "" && cpHost != "" {
			billingAddr = net.JoinHostPort(cpHost, envOr("AIGW_BILLING_PORT", "18012"))
		}
	} else {
		reportingBackend = "kafka"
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
			ReportingBackend:  reportingBackend,
			KafkaBrokers:      splitCSV(kafkaBrokersRaw),
			KafkaUsageTopic:   os.Getenv("AIGW_KAFKA_USAGE_TOPIC"),
			KafkaBillingTopic: os.Getenv("AIGW_KAFKA_BILLING_TOPIC"),
			HTTPPort:          envPort("AIGW_HTTP_PORT", "GATEWAY_HTTP_PORT"),
			HTTPSPort:         envPort("AIGW_HTTPS_PORT", "GATEWAY_HTTPS_PORT"),
			EnableLDS:         strings.EqualFold(strings.TrimSpace(os.Getenv("AIGW_ENABLE_LDS")), "true"),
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

func envPort(keys ...string) int {
	for _, k := range keys {
		if raw := strings.TrimSpace(os.Getenv(k)); raw != "" {
			if p, err := strconv.Atoi(raw); err == nil && p > 0 && p <= 65535 {
				return p
			}
		}
	}
	return 0
}

func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	return out
}
