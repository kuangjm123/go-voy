package config

import (
	"strings"
	"testing"
)

func TestParse_KafkaReportingAndRedaction(t *testing.T) {
	yamlCfg := `
node:
  id: govoy-k1
  cluster: ai-gateway
ai_gateway:
  reporting:
    usage:
      backend: kafka
      kafka:
        brokers:
          - kafka-0:9092
          - kafka-1:9092
        topic: aigw.usage.v1
        required_acks: leader
        compression: snappy
        tls:
          enabled: true
          ca_file: /etc/kafka/ca.crt
          cert_file: /etc/kafka/client.crt
          key_file: /etc/kafka/client.key
        sasl:
          mechanism: SCRAM-SHA-256
          username_env: AIGW_KAFKA_SASL_USERNAME
          password_env: AIGW_KAFKA_SASL_PASSWORD
      outbox_dir: /tmp/outbox/usage
    billing:
      backend: kafka
      kafka:
        brokers:
          - kafka-0:9092
        topic: aigw.billing.v1
        required_acks: all
      outbox_dir: /tmp/outbox/billing
static_resources:
  listeners:
    - name: http
      address: 127.0.0.1:10080
      filter_chains:
        - name: default
          filters:
            - name: envoy.filters.network.http_connection_manager
`
	cfg, err := Parse([]byte(yamlCfg))
	if err != nil {
		t.Fatalf("Parse valid kafka config failed: %v", err)
	}
	if cfg.AIGateway.Reporting.Usage.EffectiveBackend() != "kafka" {
		t.Fatalf("expected usage backend=kafka")
	}
	if cfg.AIGateway.Reporting.Billing.EffectiveBackend() != "kafka" {
		t.Fatalf("expected billing backend=kafka")
	}
	redacted := cfg.Redacted()
	if redacted.AIGateway.Reporting.Usage.Kafka.TLS.KeyFile != "[REDACTED]" {
		t.Fatalf("expected kafka tls key_file redacted, got %q", redacted.AIGateway.Reporting.Usage.Kafka.TLS.KeyFile)
	}
	if cfg.AIGateway.Reporting.Usage.Kafka.TLS.KeyFile != "/etc/kafka/client.key" {
		t.Fatalf("Redacted mutated original bootstrap")
	}
}

func TestParse_RejectsDualGRPCAndKafka(t *testing.T) {
	yamlCfg := `
ai_gateway:
  reporting:
    usage:
      backend: kafka
      grpc_address: 127.0.0.1:18011
      insecure: true
      kafka:
        brokers: ["kafka:9092"]
        topic: aigw.usage.v1
static_resources:
  listeners:
    - name: http
      address: 127.0.0.1:10080
      filter_chains:
        - name: default
          filters:
            - name: envoy.filters.network.http_connection_manager
`
	_, err := Parse([]byte(yamlCfg))
	if err == nil || !strings.Contains(err.Error(), "cannot both be configured") {
		t.Fatalf("expected dual-backend rejection error, got %v", err)
	}
}

func TestParse_EnvOverridesSwitchGRPCToKafka(t *testing.T) {
	t.Setenv("AIGW_REPORTING_BACKEND", "kafka")
	t.Setenv("AIGW_KAFKA_BROKERS", "kafka:9092,kafka2:9092")
	t.Setenv("AIGW_KAFKA_USAGE_TOPIC", "custom.usage.v1")
	t.Setenv("AIGW_KAFKA_BILLING_TOPIC", "custom.billing.v1")

	yamlCfg := `
ai_gateway:
  reporting:
    usage:
      grpc_address: control-plane:18011
      insecure: true
      outbox_dir: /tmp/usage
    billing:
      grpc_address: control-plane:18012
      insecure: true
      outbox_dir: /tmp/billing
static_resources:
  listeners:
    - name: http
      address: 127.0.0.1:10080
      filter_chains:
        - name: default
          filters:
            - name: envoy.filters.network.http_connection_manager
`
	cfg, err := Parse([]byte(yamlCfg))
	if err != nil {
		t.Fatalf("Parse with kafka env override failed: %v", err)
	}
	u := cfg.AIGateway.Reporting.Usage
	b := cfg.AIGateway.Reporting.Billing
	if u.EffectiveBackend() != "kafka" || u.GRPCAddress != "" || u.Kafka.Topic != "custom.usage.v1" || len(u.Kafka.Brokers) != 2 {
		t.Fatalf("unexpected usage config after env override: %+v %+v", u, u.Kafka)
	}
	if b.EffectiveBackend() != "kafka" || b.GRPCAddress != "" || b.Kafka.Topic != "custom.billing.v1" {
		t.Fatalf("unexpected billing config after env override: %+v %+v", b, b.Kafka)
	}
}
