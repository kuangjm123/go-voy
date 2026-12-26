package decode

import (
	"encoding/json"
	"fmt"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/structpb"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/aigw"
	"go-voy/pkg/config"
	"go-voy/pkg/routegroup"
)

// ProviderPool decodes and validates a govoy.aigw.v1.ProviderPool.
func ProviderPool(msg proto.Message) (*aigw.ProviderPool, error) {
	pb, ok := msg.(*aigwv1.ProviderPool)
	if !ok || pb == nil {
		return nil, fmt.Errorf("provider_pool: expected *aigwv1.ProviderPool, got %T", msg)
	}
	if err := aigwv1.ValidateProviderPool(pb); err != nil {
		return nil, err
	}

	var sel aigw.TargetSelectionPolicy
	switch pb.GetSelection() {
	case aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_ROUND_ROBIN:
		sel = aigw.SelectionWeightedRoundRobin
	case aigwv1.TargetSelectionPolicy_TARGET_SELECTION_WEIGHTED_RANDOM:
		sel = aigw.SelectionWeightedRandom
	default:
		return nil, fmt.Errorf("provider_pool %q: unsupported selection %s", pb.GetName(), pb.GetSelection())
	}

	targets := make([]aigw.ProviderTarget, 0, len(pb.GetTargets()))
	for _, t := range pb.GetTargets() {
		w := t.GetWeight()
		if w == 0 {
			w = 1
		}
		models := make([]aigw.ModelMapping, 0, len(t.GetModels()))
		for _, m := range t.GetModels() {
			models = append(models, aigw.ModelMapping{
				RequestedModel: m.GetRequestedModel(),
				UpstreamModel:  m.GetUpstreamModel(),
			})
		}
		targets = append(targets, aigw.ProviderTarget{
			Name:             t.GetName(),
			Cluster:          t.GetCluster(),
			CredentialSecret: t.GetCredentialSecret(),
			Weight:           w,
			Models:           models,
			Enabled:          t.GetEnabled(),
		})
	}

	var cd *aigw.CooldownConfig
	if pb.GetCooldown() != nil {
		codes := make([]int, 0, len(pb.GetCooldown().GetStatusCodes()))
		for _, c := range pb.GetCooldown().GetStatusCodes() {
			codes = append(codes, int(c))
		}
		if len(codes) == 0 {
			codes = []int{429}
		}
		scope := aigw.CooldownProviderCredential
		switch pb.GetCooldown().GetScope() {
		case aigwv1.CooldownScope_COOLDOWN_SCOPE_UNSPECIFIED, aigwv1.CooldownScope_COOLDOWN_PROVIDER_CREDENTIAL:
			scope = aigw.CooldownProviderCredential
		case aigwv1.CooldownScope_COOLDOWN_PROVIDER:
			scope = aigw.CooldownProvider
		case aigwv1.CooldownScope_COOLDOWN_CREDENTIAL:
			scope = aigw.CooldownCredential
		case aigwv1.CooldownScope_COOLDOWN_MODEL:
			scope = aigw.CooldownModel
		}
		cd = &aigw.CooldownConfig{
			Duration:    pb.GetCooldown().GetDuration().AsDuration(),
			StatusCodes: codes,
			Scope:       scope,
		}
	}

	return &aigw.ProviderPool{
		Name:      pb.GetName(),
		Targets:   targets,
		Selection: sel,
		Cooldown:  cd,
	}, nil
}

// FallbackPolicy decodes and validates a govoy.aigw.v1.FallbackPolicy.
func FallbackPolicy(msg proto.Message) (*aigw.FallbackPolicy, error) {
	pb, ok := msg.(*aigwv1.FallbackPolicy)
	if !ok || pb == nil {
		return nil, fmt.Errorf("fallback_policy: expected *aigwv1.FallbackPolicy, got %T", msg)
	}
	if err := aigwv1.ValidateFallbackPolicy(pb); err != nil {
		return nil, err
	}

	triggers := make([]aigw.FallbackTrigger, 0, len(pb.GetTriggers()))
	for _, tr := range pb.GetTriggers() {
		switch tr {
		case aigwv1.FallbackTrigger_TRIGGER_RATE_LIMITED:
			triggers = append(triggers, aigw.TriggerRateLimited)
		case aigwv1.FallbackTrigger_TRIGGER_SERVER_ERROR:
			triggers = append(triggers, aigw.TriggerServerError)
		case aigwv1.FallbackTrigger_TRIGGER_CONNECT_FAILURE:
			triggers = append(triggers, aigw.TriggerConnectFailure)
		case aigwv1.FallbackTrigger_TRIGGER_RESET:
			triggers = append(triggers, aigw.TriggerReset)
		case aigwv1.FallbackTrigger_TRIGGER_TIMEOUT:
			triggers = append(triggers, aigw.TriggerTimeout)
		default:
			return nil, fmt.Errorf("fallback_policy %q: unsupported trigger %s", pb.GetName(), tr)
		}
	}

	retriable := make([]int, 0, len(pb.GetRetriableStatusCodes()))
	for _, c := range pb.GetRetriableStatusCodes() {
		retriable = append(retriable, int(c))
	}
	if len(retriable) == 0 {
		retriable = []int{500, 502, 503, 504}
	}

	out := &aigw.FallbackPolicy{
		Name:                    pb.GetName(),
		Triggers:                triggers,
		TargetRefs:              append([]string(nil), pb.GetTargetRefs()...),
		MaxAttempts:             int(pb.GetMaxAttempts()),
		RespectRetryAfter:       pb.GetRespectRetryAfter(),
		AllowRetryNonIdempotent: pb.GetAllowRetryNonIdempotent(),
		RetriableStatusCodes:    retriable,
	}
	if pb.GetTotalTimeout() != nil {
		out.TotalTimeout = pb.GetTotalTimeout().AsDuration()
	}
	if pb.GetPerTryTimeout() != nil {
		out.PerTryTimeout = pb.GetPerTryTimeout().AsDuration()
	}
	if pb.GetMaxRetryAfter() != nil {
		out.MaxRetryAfter = pb.GetMaxRetryAfter().AsDuration()
	}
	return out, nil
}

// AiRouteConfigAny decodes and validates AiRouteConfig from an RDS
// typed_per_filter_config Any (supporting direct AiRouteConfig or Struct).
func AiRouteConfigAny(raw *anypb.Any) (*config.AIRouteConfig, error) {
	if raw == nil {
		return nil, nil
	}
	var pb aigwv1.AiRouteConfig
	if raw.GetTypeUrl() == "type.googleapis.com/google.protobuf.Struct" {
		var st structpb.Struct
		if err := anypb.UnmarshalTo(raw, &st, proto.UnmarshalOptions{}); err != nil {
			return nil, fmt.Errorf("decode AiRouteConfig struct: %w", err)
		}
		b, err := st.MarshalJSON()
		if err != nil {
			return nil, fmt.Errorf("marshal AiRouteConfig struct: %w", err)
		}
		if err := protojson.Unmarshal(b, &pb); err != nil {
			return nil, fmt.Errorf("decode AiRouteConfig json: %w", err)
		}
	} else {
		if err := anypb.UnmarshalTo(raw, &pb, proto.UnmarshalOptions{}); err != nil {
			return nil, fmt.Errorf("decode AiRouteConfig: %w", err)
		}
	}
	if err := aigwv1.ValidateAiRouteConfig(&pb); err != nil {
		return nil, err
	}
	routes := make([]config.ModelRoute, 0, len(pb.GetModelRoutes()))
	for _, mr := range pb.GetModelRoutes() {
		routes = append(routes, config.ModelRoute{
			Model:        mr.GetModel(),
			ProviderPool: mr.GetProviderPool(),
		})
	}
	return &config.AIRouteConfig{
		ProviderPool:    pb.GetProviderPool(),
		FallbackPolicy:  pb.GetFallbackPolicy(),
		RateLimitPolicy: pb.GetRateLimitPolicy(),
		QuotaPolicy:     pb.GetQuotaPolicy(),
		ModelRoutes:     routes,
		UpstreamModel:   pb.GetUpstreamModel(),
		AllowStreaming:  pb.GetAllowStreaming(),
	}, nil
}

// TeamMemberConfig decodes and validates a govoy.aigw.v1.TeamMemberConfig.
func TeamMemberConfig(msg proto.Message) (*aigw.TeamMember, error) {
	pb, ok := msg.(*aigwv1.TeamMemberConfig)
	if !ok || pb == nil {
		return nil, fmt.Errorf("team_member: expected *aigwv1.TeamMemberConfig, got %T", msg)
	}
	if err := aigwv1.ValidateTeamMemberConfig(pb); err != nil {
		return nil, err
	}
	return &aigw.TeamMember{
		Name:     pb.GetName(),
		TeamID:   pb.GetTeamId(),
		MemberID: pb.GetMemberId(),
		Role:     decodeRole(pb.GetRole()),
		Status:   decodeStatus(pb.GetStatus()),
	}, nil
}

// VirtualKeyConfig decodes and validates a govoy.aigw.v1.VirtualKeyConfig.
func VirtualKeyConfig(msg proto.Message) (*aigw.VirtualKey, error) {
	pb, ok := msg.(*aigwv1.VirtualKeyConfig)
	if !ok || pb == nil {
		return nil, fmt.Errorf("virtual_key: expected *aigwv1.VirtualKeyConfig, got %T", msg)
	}
	if err := aigwv1.ValidateVirtualKeyConfig(pb); err != nil {
		return nil, err
	}
	return &aigw.VirtualKey{
		Name:     pb.GetName(),
		KeyID:    pb.GetKeyId(),
		TeamID:   pb.GetTeamId(),
		MemberID: pb.GetMemberId(),
		Status:   decodeStatus(pb.GetStatus()),
		Verifier: aigw.VirtualKeyVerifier{
			Version:    pb.GetVerifier().GetVersion(),
			SecretName: pb.GetVerifier().GetSecretName(),
			Digest:     append([]byte(nil), pb.GetVerifier().GetDigest()...),
		},
		AllowedModels:   append([]string(nil), pb.GetAllowedModels()...),
		AllowedRoutes:   append([]string(nil), pb.GetAllowedRoutes()...),
		RateLimitPolicy: pb.GetRateLimitPolicy(),
		QuotaPolicy:     pb.GetQuotaPolicy(),
	}, nil
}

// RateLimitPolicy decodes and validates a govoy.aigw.v1.RateLimitPolicy.
func RateLimitPolicy(msg proto.Message) (*aigw.RateLimitPolicy, error) {
	pb, ok := msg.(*aigwv1.RateLimitPolicy)
	if !ok || pb == nil {
		return nil, fmt.Errorf("rate_limit_policy: expected *aigwv1.RateLimitPolicy, got %T", msg)
	}
	if err := aigwv1.ValidateRateLimitPolicy(pb); err != nil {
		return nil, err
	}
	out := &aigw.RateLimitPolicy{
		Name:        pb.GetName(),
		Scope:       decodeRateLimitScope(pb.GetScope()),
		FailureMode: decodeFailureMode(pb.GetFailureMode()),
		Estimation:  decodeEstimation(pb.GetEstimation()),
		Backend:     decodeBackend(pb.GetBackend()),
	}
	if pb.Qpm != nil {
		v := *pb.Qpm
		out.QPM = &v
	}
	if pb.Tpm != nil {
		v := *pb.Tpm
		out.TPM = &v
	}
	if pb.Concurrency != nil {
		v := *pb.Concurrency
		out.Concurrency = &v
	}
	if pb.GetOperationTimeout() != nil {
		out.OperationTimeout = pb.GetOperationTimeout().AsDuration()
	}
	return out, nil
}

// QuotaPolicy decodes and validates a govoy.aigw.v1.QuotaPolicy.
func QuotaPolicy(msg proto.Message) (*aigw.QuotaPolicy, error) {
	pb, ok := msg.(*aigwv1.QuotaPolicy)
	if !ok || pb == nil {
		return nil, fmt.Errorf("quota_policy: expected *aigwv1.QuotaPolicy, got %T", msg)
	}
	if err := aigwv1.ValidateQuotaPolicy(pb); err != nil {
		return nil, err
	}
	tz := pb.GetTimezone()
	if tz == "" {
		tz = "UTC"
	}
	out := &aigw.QuotaPolicy{
		Name:           pb.GetName(),
		Period:         decodeQuotaPeriod(pb.GetPeriod()),
		Timezone:       tz,
		Unit:           decodeQuotaUnit(pb.GetUnit()),
		Currency:       pb.GetCurrency(),
		HardLimit:      pb.GetHardLimit(),
		MaxReservation: pb.GetMaxReservation(),
		FailureMode:    decodeFailureMode(pb.GetFailureMode()),
	}
	if pb.SoftLimit != nil {
		v := *pb.SoftLimit
		out.SoftLimit = &v
	}
	return out, nil
}

// RouteGroupConfig decodes and validates a govoy.aigw.v1.RouteGroupConfig.
func RouteGroupConfig(msg proto.Message) (string, *routegroup.Group, error) {
	pb, ok := msg.(*aigwv1.RouteGroupConfig)
	if !ok || pb == nil {
		return "", nil, fmt.Errorf("route_group: expected *aigwv1.RouteGroupConfig, got %T", msg)
	}
	if pb.GetName() == "" {
		return "", nil, fmt.Errorf("route_group: name is required")
	}
	var g routegroup.Group
	if raw := pb.GetSpecJson(); raw != "" {
		if err := json.Unmarshal([]byte(raw), &g); err != nil {
			return "", nil, fmt.Errorf("route_group %q: invalid spec_json: %w", pb.GetName(), err)
		}
	}
	if g.ID == "" {
		g.ID = pb.GetId()
	}
	if g.TeamID == "" {
		g.TeamID = pb.GetTeamId()
	}
	if pb.GetVersion() > 0 {
		g.Version = pb.GetVersion()
	}
	if err := routegroup.ValidateGroup(&g); err != nil {
		return "", nil, fmt.Errorf("route_group %q: %w", pb.GetName(), err)
	}
	return pb.GetName(), &g, nil
}

func decodeStatus(s aigwv1.Status) aigw.Status {
	if s == aigwv1.Status_STATUS_DISABLED {
		return aigw.StatusDisabled
	}
	return aigw.StatusActive
}

func decodeRole(r aigwv1.Role) aigw.Role {
	switch r {
	case aigwv1.Role_ROLE_OWNER:
		return aigw.RoleOwner
	case aigwv1.Role_ROLE_ADMIN:
		return aigw.RoleAdmin
	case aigwv1.Role_ROLE_MEMBER:
		return aigw.RoleMember
	case aigwv1.Role_ROLE_VIEWER:
		return aigw.RoleViewer
	default:
		return 0
	}
}

func decodeRateLimitScope(s aigwv1.RateLimitPolicy_Scope) aigw.RateLimitScope {
	switch s {
	case aigwv1.RateLimitPolicy_SCOPE_KEY:
		return aigw.ScopeKey
	case aigwv1.RateLimitPolicy_SCOPE_MEMBER:
		return aigw.ScopeMember
	case aigwv1.RateLimitPolicy_SCOPE_TEAM:
		return aigw.ScopeTeam
	case aigwv1.RateLimitPolicy_SCOPE_MODEL:
		return aigw.ScopeModel
	case aigwv1.RateLimitPolicy_SCOPE_PROVIDER:
		return aigw.ScopeProvider
	default:
		return aigw.ScopeKey
	}
}

func decodeFailureMode(m aigwv1.FailureMode) aigw.FailureMode {
	if m == aigwv1.FailureMode_FAIL_OPEN {
		return aigw.FailOpen
	}
	return aigw.FailClosed
}

func decodeEstimation(e aigwv1.TokenEstimationStrategy) aigw.TokenEstimationStrategy {
	switch e {
	case aigwv1.TokenEstimationStrategy_ESTIMATION_MAX_TOKENS_ONLY:
		return aigw.EstimationMaxTokensOnly
	case aigwv1.TokenEstimationStrategy_ESTIMATION_PROVIDER_TOKENIZER:
		return aigw.EstimationProviderTokenizer
	default:
		return aigw.EstimationCharsDiv4
	}
}

func decodeBackend(b aigwv1.RateLimitPolicy_Backend) aigw.RateLimitBackend {
	if b == aigwv1.RateLimitPolicy_BACKEND_LOCAL {
		return aigw.BackendLocal
	}
	return aigw.BackendRedis
}

func decodeQuotaPeriod(p aigwv1.QuotaPolicy_Period) aigw.QuotaPeriod {
	if p == aigwv1.QuotaPolicy_PERIOD_MONTHLY {
		return aigw.PeriodMonthly
	}
	return aigw.PeriodDaily
}

func decodeQuotaUnit(u aigwv1.QuotaPolicy_Unit) aigw.QuotaUnit {
	if u == aigwv1.QuotaPolicy_UNIT_MICROS {
		return aigw.UnitMicros
	}
	return aigw.UnitTokens
}
