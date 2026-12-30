// Package aigwv1_test locks the wire contract of api/aigw/v1.
//
// These assertions are about the ABI, not about Go ergonomics. A changed field
// number, wire type, enum value or resource name must fail here before a
// control plane and a data plane can silently disagree about the same bytes.
//
// The golden files under testdata/golden are the fixed wire encoding of one
// representative value per root resource. They are not snapshots of the Go
// structs: they are the bytes that go over ADS. Update them only as part of a
// reviewed breaking change:
//
//	go test ./api/aigw/v1 -run TestGoldenWireBytes -update
package aigwv1_test

import (
	"bytes"
	"encoding/hex"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"

	aigwv1 "go-voy/api/aigw/v1"
)

const typeURLPrefix = "type.googleapis.com/"

var updateGolden = flag.Bool("update", false, "rewrite testdata/golden/*.hex from the current messages")

// contractCase is one root xDS resource. typeURL is written as a literal, not
// derived from the Go type: the literal is the contract, so renaming the proto
// message or package must fail rather than silently follow.
type contractCase struct {
	name    string
	typeURL string
	msg     func() proto.Message
}

// contractCases must stay in sync with the six root resources documented in
// config.proto. Adding a seventh resource is a contract change: add it here and
// add its golden file in the same commit.
func contractCases() []contractCase {
	return []contractCase{
		{
			name:    "team_config",
			typeURL: typeURLPrefix + "govoy.aigw.v1.TeamConfig",
			msg: func() proto.Message {
				return &aigwv1.TeamConfig{
					Name:              "team/team_alpha",
					TeamId:            "team_alpha",
					Status:            aigwv1.Status_STATUS_ACTIVE,
					Priority:          aigwv1.TrafficPriority_PRIORITY_P1_NORMAL,
					RateLimitPolicies: []string{"ratelimit/team_standard"},
					QuotaPolicies:     []string{"quota/team_monthly"},
				}
			},
		},
		{
			name:    "pricing_catalog",
			typeURL: typeURLPrefix + "govoy.aigw.v1.PricingCatalog",
			msg: func() proto.Message {
				return &aigwv1.PricingCatalog{
					Name:                      "pricing/default",
					PricingVersion:            "v1",
					BaseCurrency:              "USD",
					UnpricedModelPolicy:       "DEFAULT_RATE",
					DefaultInputMicrosPer_1M:  10_000_000,
					DefaultOutputMicrosPer_1M: 10_000_000,
				}
			},
		},
		{
			name:    "team_member",
			typeURL: typeURLPrefix + "govoy.aigw.v1.TeamMemberConfig",
			msg: func() proto.Message {
				return &aigwv1.TeamMemberConfig{
					Name:     "tm/team_alpha/member_001",
					TeamId:   "team_alpha",
					MemberId: "member_001",
					Role:     aigwv1.Role_ROLE_MEMBER,
					Status:   aigwv1.Status_STATUS_ACTIVE,
					UserId:   "usr_001",
				}
			},
		},
		{
			name:    "virtual_key",
			typeURL: typeURLPrefix + "govoy.aigw.v1.VirtualKeyConfig",
			msg: func() proto.Message {
				return &aigwv1.VirtualKeyConfig{
					Name:     "vk/vk_0123456789abcdef",
					KeyId:    "vk_0123456789abcdef",
					TeamId:   "team_alpha",
					MemberId: "member_001",
					Verifier: &aigwv1.VirtualKeyVerifier{
						Algorithm:  aigwv1.VirtualKeyVerifier_ALGORITHM_HMAC_SHA256,
						Version:    3,
						SecretName: "aigw/vkey-hmac",
						Digest:     hmacDigest(),
					},
					Status:            aigwv1.Status_STATUS_ACTIVE,
					AllowedModels:     []string{"gpt-4o", "*"},
					AllowedRoutes:     []string{"ai_chat"},
					RateLimitPolicies: []string{"ratelimit/team_standard"},
				}
			},
		},
		{
			name:    "provider_pool",
			typeURL: typeURLPrefix + "govoy.aigw.v1.ProviderPool",
			msg: func() proto.Message {
				return &aigwv1.ProviderPool{
					Name: "pool/openai_primary",
					Targets: []*aigwv1.ProviderTarget{
						{
							Name:             "openai-key-1",
							Cluster:          "cluster_openai",
							CredentialSecret: "cred/openai-1",
							Weight:           2,
							Models: []*aigwv1.ModelMapping{
								{RequestedModel: "gpt-4o", UpstreamModel: "gpt-4o-2024-08-06"},
							},
							Enabled: true,
						},
						{
							Name:             "openai-key-2",
							Cluster:          "cluster_openai",
							CredentialSecret: "cred/openai-2",
							Weight:           1,
							Enabled:          true,
						},
					},
					Selection: aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN,
					Cooldown: &aigwv1.Cooldown{
						Duration:    durationpb.New(30 * time.Second),
						StatusCodes: []uint32{429, 503},
						Scope:       aigwv1.CooldownScope_COOLDOWN_PROVIDER_CREDENTIAL,
					},
				}
			},
		},
		{
			name:    "fallback_policy",
			typeURL: typeURLPrefix + "govoy.aigw.v1.FallbackPolicy",
			msg: func() proto.Message {
				return &aigwv1.FallbackPolicy{
					Name: "fallback/openai_to_selfhosted",
					Triggers: []aigwv1.FallbackTrigger{
						aigwv1.FallbackTrigger_TRIGGER_RATE_LIMITED,
						aigwv1.FallbackTrigger_TRIGGER_CONNECT_FAILURE,
						aigwv1.FallbackTrigger_TRIGGER_TIMEOUT,
					},
					TargetRefs:              []string{"pool/openai_primary", "pool/selfhosted/target/vllm-1"},
					MaxAttempts:             3,
					TotalTimeout:            durationpb.New(20 * time.Second),
					PerTryTimeout:           durationpb.New(8 * time.Second),
					RespectRetryAfter:       true,
					MaxRetryAfter:           durationpb.New(5 * time.Second),
					AllowRetryNonIdempotent: true,
					RetriableStatusCodes:    []uint32{500, 502, 503, 504},
				}
			},
		},
		{
			name:    "rate_limit_policy",
			typeURL: typeURLPrefix + "govoy.aigw.v1.RateLimitPolicy",
			msg: func() proto.Message {
				return &aigwv1.RateLimitPolicy{
					Name:             "ratelimit/team_standard",
					Qpm:              proto.Uint64(600),
					Burst:            proto.Uint64(100),
					Tpm:              proto.Uint64(120000),
					Concurrency:      proto.Uint32(32),
					FailureMode:      aigwv1.FailureMode_FAIL_CLOSED,
					OperationTimeout: durationpb.New(50 * time.Millisecond),
					Estimation:       aigwv1.TokenEstimationStrategy_ESTIMATION_CHARS_DIV_4,
					Backend:          aigwv1.RateLimitPolicy_BACKEND_REDIS,
					EnforcementMode:  aigwv1.EnforcementMode_ENFORCEMENT_ENFORCE,
				}
			},
		},
		{
			name:    "quota_policy",
			typeURL: typeURLPrefix + "govoy.aigw.v1.QuotaPolicy",
			msg: func() proto.Message {
				return &aigwv1.QuotaPolicy{
					Name:           "quota/team_monthly",
					Period:         aigwv1.QuotaPolicy_PERIOD_MONTHLY,
					Timezone:       "Asia/Shanghai",
					Unit:           aigwv1.QuotaPolicy_UNIT_MICROS,
					Currency:       "USD",
					HardLimit:      5_000_000,
					SoftLimit:      proto.Uint64(4_000_000),
					MaxReservation: 100_000,
					FailureMode:    aigwv1.FailureMode_FAIL_CLOSED,
				}
			},
		},
	}
}

// hmacDigest returns a deterministic 32-byte value so the golden bytes are
// stable across runs. The content is irrelevant; its length and wire encoding
// are what the contract covers.
func hmacDigest() []byte {
	d := make([]byte, 32)
	for i := range d {
		d[i] = byte(i)
	}
	return d
}

// TestRootResourceTypeURLs pins the six ADS type URLs. anypb.New derives the
// URL from the proto full name, so a rename would otherwise "work" while
// breaking every control plane that already sends the old string.
func TestRootResourceTypeURLs(t *testing.T) {
	cases := contractCases()
	if len(cases) != 8 {
		t.Fatalf("expected the eight root resources, got %d", len(cases))
	}

	seen := make(map[string]string, len(cases))
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			msg := tc.msg()
			anyMsg, err := anypb.New(msg)
			if err != nil {
				t.Fatalf("anypb.New(%T): %v", msg, err)
			}
			if anyMsg.TypeUrl != tc.typeURL {
				t.Errorf("Any.TypeUrl = %q, want %q", anyMsg.TypeUrl, tc.typeURL)
			}
			if !strings.HasPrefix(anyMsg.TypeUrl, typeURLPrefix) {
				t.Errorf("Any.TypeUrl %q is missing the %q prefix", anyMsg.TypeUrl, typeURLPrefix)
			}
			fullName := string(msg.ProtoReflect().Descriptor().FullName())
			if want := strings.TrimPrefix(tc.typeURL, typeURLPrefix); fullName != want {
				t.Errorf("proto full name = %q, want %q", fullName, want)
			}
		})
		seen[tc.typeURL] = tc.name
	}
	if len(seen) != len(cases) {
		t.Fatalf("type URLs are not unique: %v", seen)
	}
}

// TestAnyRoundTrip proves a resource survives the exact ADS representation:
// resource -> Any -> wire bytes -> Any -> resource, with no field loss.
func TestAnyRoundTrip(t *testing.T) {
	for _, tc := range contractCases() {
		t.Run(tc.name, func(t *testing.T) {
			original := tc.msg()

			originalAny, err := anypb.New(original)
			if err != nil {
				t.Fatalf("anypb.New(%T): %v", original, err)
			}
			wire, err := proto.Marshal(originalAny)
			if err != nil {
				t.Fatalf("marshal Any: %v", err)
			}

			var decodedAny anypb.Any
			if err := proto.Unmarshal(wire, &decodedAny); err != nil {
				t.Fatalf("unmarshal Any: %v", err)
			}
			if decodedAny.TypeUrl != tc.typeURL {
				t.Errorf("decoded Any.TypeUrl = %q, want %q", decodedAny.TypeUrl, tc.typeURL)
			}

			decoded := original.ProtoReflect().New().Interface()
			if err := decodedAny.UnmarshalTo(decoded); err != nil {
				t.Fatalf("Any.UnmarshalTo(%T): %v", decoded, err)
			}
			if !proto.Equal(original, decoded) {
				t.Errorf("round trip lost data\nwant: %s\ngot:  %s",
					prototext.Format(original), prototext.Format(decoded))
			}
		})
	}
}

// TestGoldenWireBytes pins one fixed encoding per root resource. This is the
// check that catches a field number change that survived review, because the
// bytes move even when the JSON/proto text looks the same.
func TestGoldenWireBytes(t *testing.T) {
	for _, tc := range contractCases() {
		t.Run(tc.name, func(t *testing.T) {
			got, err := proto.MarshalOptions{Deterministic: true}.Marshal(tc.msg())
			if err != nil {
				t.Fatalf("marshal %s: %v", tc.name, err)
			}

			path := filepath.Join("testdata", "golden", tc.name+".hex")
			if *updateGolden {
				if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
					t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
				}
				if err := os.WriteFile(path, []byte(hex.EncodeToString(got)+"\n"), 0o644); err != nil {
					t.Fatalf("write golden %s: %v", path, err)
				}
				t.Logf("updated %s (%d bytes)", path, len(got))
				return
			}

			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read golden %s: %v\nrun: go test ./api/aigw/v1 -run TestGoldenWireBytes -update", path, err)
			}
			want, err := hex.DecodeString(strings.TrimSpace(string(raw)))
			if err != nil {
				t.Fatalf("golden %s is not valid hex: %v", path, err)
			}
			if !bytes.Equal(got, want) {
				t.Errorf("wire bytes changed for %s: a field number, type or value moved.\n"+
					"Only update the golden as part of a reviewed breaking change.\n"+
					"got  (%d bytes): %x\nwant (%d bytes): %x",
					tc.name, len(got), got, len(want), want)
			}
		})
	}
}
