package aigwv1_test

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	aigwv1 "go-voy/api/aigw/v1"
)

// TestValidExamplesPassValidation proves every valid root resource example in
// contractCases plus both standard Envoy extension payloads pass validation.
func TestValidExamplesPassValidation(t *testing.T) {
	for _, tc := range contractCases() {
		t.Run(tc.name, func(t *testing.T) {
			if err := aigwv1.ValidateResource(tc.msg()); err != nil {
				t.Fatalf("valid %s rejected: %v", tc.name, err)
			}
		})
	}

	extensions := []struct {
		name string
		msg  proto.Message
	}{
		{
			name: "provider_cluster_config",
			msg: &aigwv1.ProviderClusterConfig{
				Provider:          "openai",
				BaseUrl:           "https://api.openai.com",
				ApiStyle:          aigwv1.ApiStyle_API_STYLE_OPENAI_CHAT_COMPLETIONS,
				SupportsStreaming: false,
			},
		},
		{
			name: "ai_route_config",
			msg: &aigwv1.AiRouteConfig{
				ProviderPool:    "pool/openai_primary",
				FallbackPolicy:  "fallback/openai_to_selfhosted",
				RateLimitPolicy: "ratelimit/team_standard",
				QuotaPolicy:     "quota/team_monthly",
				ModelRoutes: []*aigwv1.ModelRoute{
					{Model: "gpt-4o", ProviderPool: "pool/openai_primary"},
					{Model: "*", ProviderPool: "pool/selfhosted"},
				},
				UpstreamModel:  "gpt-4o-2024-08-06",
				AllowStreaming: false,
			},
		},
	}
	for _, tc := range extensions {
		t.Run(tc.name, func(t *testing.T) {
			if err := aigwv1.ValidateResource(tc.msg); err != nil {
				t.Fatalf("valid %s rejected: %v", tc.name, err)
			}
		})
	}
}

// TestInvalidExamplesRejected covers M0 acceptance: every custom resource and
// extension payload has concrete invalid examples that fail validation.
func TestInvalidExamplesRejected(t *testing.T) {
	cases := []struct {
		name string
		msg  proto.Message
	}{
		// 1. TeamMemberConfig invalid examples
		{
			name: "team_member/name_mismatch",
			msg: &aigwv1.TeamMemberConfig{
				Name:     "tm/other/member_001",
				TeamId:   "team_alpha",
				MemberId: "member_001",
				Role:     aigwv1.Role_ROLE_MEMBER,
				Status:   aigwv1.Status_STATUS_ACTIVE,
			},
		},
		{
			name: "team_member/unspecified_status",
			msg: &aigwv1.TeamMemberConfig{
				Name:     "tm/team_alpha/member_001",
				TeamId:   "team_alpha",
				MemberId: "member_001",
				Role:     aigwv1.Role_ROLE_MEMBER,
				Status:   aigwv1.Status_STATUS_UNSPECIFIED,
			},
		},

		// 2. VirtualKeyConfig invalid examples
		{
			name: "virtual_key/bad_key_id_prefix",
			msg: &aigwv1.VirtualKeyConfig{
				Name:     "vk/sk_0123456789abcdef",
				KeyId:    "sk_0123456789abcdef",
				TeamId:   "team_alpha",
				MemberId: "member_001",
				Verifier: &aigwv1.VirtualKeyVerifier{
					Algorithm:  aigwv1.VirtualKeyVerifier_ALGORITHM_HMAC_SHA256,
					Version:    1,
					SecretName: "aigw/vkey-hmac",
					Digest:     hmacDigest(),
				},
				Status: aigwv1.Status_STATUS_ACTIVE,
			},
		},
		{
			name: "virtual_key/short_digest",
			msg: &aigwv1.VirtualKeyConfig{
				Name:     "vk/vk_0123456789abcdef",
				KeyId:    "vk_0123456789abcdef",
				TeamId:   "team_alpha",
				MemberId: "member_001",
				Verifier: &aigwv1.VirtualKeyVerifier{
					Algorithm:  aigwv1.VirtualKeyVerifier_ALGORITHM_HMAC_SHA256,
					Version:    1,
					SecretName: "aigw/vkey-hmac",
					Digest:     []byte("too-short"),
				},
				Status: aigwv1.Status_STATUS_ACTIVE,
			},
		},
		{
			name: "virtual_key/bad_quota_ref",
			msg: &aigwv1.VirtualKeyConfig{
				Name:     "vk/vk_0123456789abcdef",
				KeyId:    "vk_0123456789abcdef",
				TeamId:   "team_alpha",
				MemberId: "member_001",
				Verifier: &aigwv1.VirtualKeyVerifier{
					Algorithm:  aigwv1.VirtualKeyVerifier_ALGORITHM_HMAC_SHA256,
					Version:    1,
					SecretName: "aigw/vkey-hmac",
					Digest:     hmacDigest(),
				},
				Status:      aigwv1.Status_STATUS_ACTIVE,
				QuotaPolicy: "wrong_prefix/team_monthly",
			},
		},

		// 3. ProviderPool invalid examples
		{
			name: "provider_pool/empty_targets",
			msg: &aigwv1.ProviderPool{
				Name:      "pool/empty",
				Selection: aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN,
			},
		},
		{
			name: "provider_pool/duplicate_target_name",
			msg: &aigwv1.ProviderPool{
				Name:      "pool/openai",
				Selection: aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN,
				Targets: []*aigwv1.ProviderTarget{
					{Name: "t1", Cluster: "c1", CredentialSecret: "cred/1", Enabled: true},
					{Name: "t1", Cluster: "c1", CredentialSecret: "cred/2", Enabled: true},
				},
			},
		},
		{
			name: "provider_pool/missing_credential_secret",
			msg: &aigwv1.ProviderPool{
				Name:      "pool/openai",
				Selection: aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN,
				Targets: []*aigwv1.ProviderTarget{
					{Name: "t1", Cluster: "c1", CredentialSecret: "", Enabled: true},
				},
			},
		},

		// 4. FallbackPolicy invalid examples
		{
			name: "fallback_policy/empty_triggers",
			msg: &aigwv1.FallbackPolicy{
				Name:        "fallback/empty",
				MaxAttempts: 2,
			},
		},
		{
			name: "fallback_policy/per_try_exceeds_total_timeout",
			msg: &aigwv1.FallbackPolicy{
				Name:          "fallback/bad_timeout",
				Triggers:      []aigwv1.FallbackTrigger{aigwv1.FallbackTrigger_TRIGGER_RATE_LIMITED},
				TargetRefs:    []string{"pool/backup"},
				MaxAttempts:   2,
				TotalTimeout:  durationpb.New(5 * time.Second),
				PerTryTimeout: durationpb.New(10 * time.Second),
			},
		},
		{
			name: "fallback_policy/respect_retry_after_without_cap",
			msg: &aigwv1.FallbackPolicy{
				Name:              "fallback/no_cap",
				Triggers:          []aigwv1.FallbackTrigger{aigwv1.FallbackTrigger_TRIGGER_RATE_LIMITED},
				MaxAttempts:       2,
				RespectRetryAfter: true,
			},
		},
		{
			name: "fallback_policy/bad_target_ref",
			msg: &aigwv1.FallbackPolicy{
				Name:        "fallback/bad_ref",
				Triggers:    []aigwv1.FallbackTrigger{aigwv1.FallbackTrigger_TRIGGER_RATE_LIMITED},
				TargetRefs:  []string{"cluster/not-a-pool"},
				MaxAttempts: 2,
			},
		},

		// 5. RateLimitPolicy invalid examples
		{
			name: "rate_limit_policy/unspecified_failure_mode",
			msg: &aigwv1.RateLimitPolicy{
				Name:        "ratelimit/no_fail_mode",
				Scope:       aigwv1.RateLimitPolicy_SCOPE_KEY,
				Qpm:         proto.Uint64(60),
				Backend:     aigwv1.RateLimitPolicy_BACKEND_REDIS,
				FailureMode: aigwv1.FailureMode_FAILURE_MODE_UNSPECIFIED,
			},
		},
		{
			name: "rate_limit_policy/zero_qpm",
			msg: &aigwv1.RateLimitPolicy{
				Name:        "ratelimit/zero_qpm",
				Scope:       aigwv1.RateLimitPolicy_SCOPE_KEY,
				Qpm:         proto.Uint64(0),
				Backend:     aigwv1.RateLimitPolicy_BACKEND_REDIS,
				FailureMode: aigwv1.FailureMode_FAIL_CLOSED,
			},
		},
		{
			name: "rate_limit_policy/tpm_without_estimation",
			msg: &aigwv1.RateLimitPolicy{
				Name:        "ratelimit/no_est",
				Scope:       aigwv1.RateLimitPolicy_SCOPE_TEAM,
				Tpm:         proto.Uint64(10000),
				Backend:     aigwv1.RateLimitPolicy_BACKEND_REDIS,
				FailureMode: aigwv1.FailureMode_FAIL_CLOSED,
			},
		},

		// 6. QuotaPolicy invalid examples
		{
			name: "quota_policy/invalid_timezone",
			msg: &aigwv1.QuotaPolicy{
				Name:           "quota/bad_tz",
				Period:         aigwv1.QuotaPolicy_PERIOD_DAILY,
				Timezone:       "Mars/Olympus_Mons",
				Unit:           aigwv1.QuotaPolicy_UNIT_TOKENS,
				HardLimit:      100000,
				MaxReservation: 10000,
				FailureMode:    aigwv1.FailureMode_FAIL_CLOSED,
			},
		},
		{
			name: "quota_policy/micros_missing_currency",
			msg: &aigwv1.QuotaPolicy{
				Name:           "quota/no_currency",
				Period:         aigwv1.QuotaPolicy_PERIOD_MONTHLY,
				Unit:           aigwv1.QuotaPolicy_UNIT_MICROS,
				HardLimit:      5_000_000,
				MaxReservation: 100_000,
				FailureMode:    aigwv1.FailureMode_FAIL_CLOSED,
			},
		},
		{
			name: "quota_policy/tokens_with_currency",
			msg: &aigwv1.QuotaPolicy{
				Name:           "quota/tokens_currency",
				Period:         aigwv1.QuotaPolicy_PERIOD_DAILY,
				Unit:           aigwv1.QuotaPolicy_UNIT_TOKENS,
				Currency:       "USD",
				HardLimit:      100000,
				MaxReservation: 10000,
				FailureMode:    aigwv1.FailureMode_FAIL_CLOSED,
			},
		},
		{
			name: "quota_policy/max_reservation_exceeds_hard_limit",
			msg: &aigwv1.QuotaPolicy{
				Name:           "quota/bad_res",
				Period:         aigwv1.QuotaPolicy_PERIOD_DAILY,
				Unit:           aigwv1.QuotaPolicy_UNIT_TOKENS,
				HardLimit:      1000,
				MaxReservation: 2000,
				FailureMode:    aigwv1.FailureMode_FAIL_CLOSED,
			},
		},

		// 7. ProviderClusterConfig invalid examples
		{
			name: "provider_cluster_config/http_scheme_rejected",
			msg: &aigwv1.ProviderClusterConfig{
				Provider: "openai",
				BaseUrl:  "http://api.openai.com",
				ApiStyle: aigwv1.ApiStyle_API_STYLE_OPENAI_CHAT_COMPLETIONS,
			},
		},
		{
			name: "provider_cluster_config/path_in_base_url_rejected",
			msg: &aigwv1.ProviderClusterConfig{
				Provider: "openai",
				BaseUrl:  "https://api.openai.com/v1",
				ApiStyle: aigwv1.ApiStyle_API_STYLE_OPENAI_CHAT_COMPLETIONS,
			},
		},

		// 8. AiRouteConfig invalid examples
		{
			name: "ai_route_config/no_pool_or_routes",
			msg:  &aigwv1.AiRouteConfig{},
		},
		{
			name: "ai_route_config/duplicate_model_route",
			msg: &aigwv1.AiRouteConfig{
				ProviderPool: "pool/openai_primary",
				ModelRoutes: []*aigwv1.ModelRoute{
					{Model: "gpt-4o", ProviderPool: "pool/a"},
					{Model: "gpt-4o", ProviderPool: "pool/b"},
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := aigwv1.ValidateResource(tc.msg); err == nil {
				t.Fatalf("expected validation error for invalid case %s", tc.name)
			}
		})
	}
}
