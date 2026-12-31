package aigwv1

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"
	_ "time/tzdata"

	"google.golang.org/protobuf/proto"
)

var (
	keyIDPattern      = regexp.MustCompile(`^vk_[a-z0-9_]{5,29}$`)
	targetNamePattern = regexp.MustCompile(`^[a-z0-9_][a-z0-9_.-]{0,63}$`)
	resSegPattern     = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,63}$`)
	currencyPattern   = regexp.MustCompile(`^[A-Z]{3}$`)
)

// ValidateResource validates any AI Gateway configuration proto message.
func ValidateResource(msg proto.Message) error {
	switch m := msg.(type) {
	case *TeamConfig:
		return ValidateTeamConfig(m)
	case *PricingCatalog:
		return ValidatePricingCatalog(m)
	case *TeamMemberConfig:
		return ValidateTeamMemberConfig(m)
	case *VirtualKeyConfig:
		return ValidateVirtualKeyConfig(m)
	case *ProviderPool:
		return ValidateProviderPool(m)
	case *FallbackPolicy:
		return ValidateFallbackPolicy(m)
	case *RateLimitPolicy:
		return ValidateRateLimitPolicy(m)
	case *QuotaPolicy:
		return ValidateQuotaPolicy(m)
	case *ProviderClusterConfig:
		return ValidateProviderClusterConfig(m)
	case *AiRouteConfig:
		return ValidateAiRouteConfig(m)
	default:
		return fmt.Errorf("aigw: unsupported config resource type %T", msg)
	}
}

// ValidateTeamConfig enforces the TeamConfig contract in config.proto.
func ValidateTeamConfig(m *TeamConfig) error {
	if m == nil {
		return errors.New("team_config: message is nil")
	}
	if !resSegPattern.MatchString(m.GetTeamId()) {
		return fmt.Errorf("team_config: invalid team_id %q", m.GetTeamId())
	}
	wantName := "team/" + m.GetTeamId()
	if m.GetName() != wantName {
		return fmt.Errorf("team_config: name %q must match %q", m.GetName(), wantName)
	}
	if m.GetStatus() == Status_STATUS_UNSPECIFIED {
		return errors.New("team_config: status is required")
	}
	if err := validatePolicyList("team_config: rate_limit_policies", m.GetRateLimitPolicies(), "ratelimit/"); err != nil {
		return err
	}
	if err := validatePolicyList("team_config: quota_policies", m.GetQuotaPolicies(), "quota/"); err != nil {
		return err
	}
	return nil
}

// ValidatePricingCatalog enforces the PricingCatalog contract in config.proto.
func ValidatePricingCatalog(m *PricingCatalog) error {
	if m == nil {
		return errors.New("pricing_catalog: message is nil")
	}
	if m.GetName() == "" {
		return errors.New("pricing_catalog: name is required")
	}
	if m.GetBaseCurrency() != "" && !currencyPattern.MatchString(m.GetBaseCurrency()) {
		return fmt.Errorf("pricing_catalog: base_currency %q must be a 3-letter ISO-4217 code", m.GetBaseCurrency())
	}
	switch m.GetUnpricedModelPolicy() {
	case "", "DEFAULT_RATE", "TOKEN_ONLY", "REJECT":
	default:
		return fmt.Errorf("pricing_catalog: unsupported unpriced_model_policy %q", m.GetUnpricedModelPolicy())
	}
	if m.GetDefaultInputMicrosPer_1M() < 0 || m.GetDefaultOutputMicrosPer_1M() < 0 {
		return errors.New("pricing_catalog: default micros per 1m must be >= 0")
	}
	return nil
}

// ValidateModelMatch enforces legal ModelMatch combinations:
//  1. models non-empty && per_model=false (multiple models require bucket_name)
//  2. models empty && per_model=true
//  3. both empty
//
// Rejects models non-empty && per_model=true.
func ValidateModelMatch(mm *ModelMatch) error {
	if mm == nil {
		return nil
	}
	hasModels := len(mm.GetModels()) > 0
	if hasModels && mm.GetPerModel() {
		return errors.New("model_match: cannot set both models and per_model=true")
	}
	if hasModels {
		seen := make(map[string]struct{}, len(mm.GetModels()))
		for i, mod := range mm.GetModels() {
			s := strings.TrimSpace(mod)
			if s == "" {
				return fmt.Errorf("model_match: models[%d] cannot be empty", i)
			}
			if _, dup := seen[s]; dup {
				return fmt.Errorf("model_match: duplicate model %q", s)
			}
			seen[s] = struct{}{}
		}
		if len(mm.GetModels()) > 1 && strings.TrimSpace(mm.GetBucketName()) == "" {
			return errors.New("model_match: bucket_name is required when multiple models are specified")
		}
		if bn := strings.TrimSpace(mm.GetBucketName()); bn != "" && !resSegPattern.MatchString(bn) {
			return fmt.Errorf("model_match: invalid bucket_name %q", bn)
		}
	} else if !mm.GetPerModel() && strings.TrimSpace(mm.GetBucketName()) != "" {
		return errors.New("model_match: bucket_name cannot be set when models is empty")
	}
	return nil
}

func validatePolicyList(field string, list []string, prefix string) error {
	seen := make(map[string]struct{}, len(list))
	for i, name := range list {
		if err := validatePrefixedName(name, prefix); err != nil {
			return fmt.Errorf("%s[%d]: %w", field, i, err)
		}
		if _, dup := seen[name]; dup {
			return fmt.Errorf("%s: duplicate policy %q", field, name)
		}
		seen[name] = struct{}{}
	}
	return nil
}

func validatePrefixedName(name, prefix string) error {
	if !strings.HasPrefix(name, prefix) {
		return fmt.Errorf("name %q must have prefix %q", name, prefix)
	}
	suffix := strings.TrimPrefix(name, prefix)
	if !resSegPattern.MatchString(suffix) {
		return fmt.Errorf("name %q has invalid suffix %q", name, suffix)
	}
	return nil
}

// ValidateTeamMemberConfig enforces the TeamMemberConfig contract in config.proto.
func ValidateTeamMemberConfig(m *TeamMemberConfig) error {
	if m == nil {
		return errors.New("team_member: message is nil")
	}
	if !resSegPattern.MatchString(m.GetTeamId()) {
		return fmt.Errorf("team_member: invalid team_id %q", m.GetTeamId())
	}
	if !resSegPattern.MatchString(m.GetMemberId()) {
		return fmt.Errorf("team_member: invalid member_id %q", m.GetMemberId())
	}
	wantName := fmt.Sprintf("tm/%s/%s", m.GetTeamId(), m.GetMemberId())
	if m.GetName() != wantName {
		return fmt.Errorf("team_member: name %q must match %q", m.GetName(), wantName)
	}
	if m.GetRole() == Role_ROLE_UNSPECIFIED {
		return errors.New("team_member: role is required")
	}
	if m.GetStatus() == Status_STATUS_UNSPECIFIED {
		return errors.New("team_member: status is required")
	}
	if err := validatePolicyList("team_member: rate_limit_policies", m.GetRateLimitPolicies(), "ratelimit/"); err != nil {
		return err
	}
	if err := validatePolicyList("team_member: quota_policies", m.GetQuotaPolicies(), "quota/"); err != nil {
		return err
	}
	return nil
}

// ValidateVirtualKeyConfig enforces the VirtualKeyConfig contract in config.proto.
func ValidateVirtualKeyConfig(m *VirtualKeyConfig) error {
	if m == nil {
		return errors.New("virtual_key: message is nil")
	}
	if !keyIDPattern.MatchString(m.GetKeyId()) {
		return fmt.Errorf("virtual_key: invalid key_id %q", m.GetKeyId())
	}
	wantName := "vk/" + m.GetKeyId()
	if m.GetName() != wantName {
		return fmt.Errorf("virtual_key: name %q must match %q", m.GetName(), wantName)
	}
	if !resSegPattern.MatchString(m.GetTeamId()) {
		return fmt.Errorf("virtual_key: invalid team_id %q", m.GetTeamId())
	}
	if !resSegPattern.MatchString(m.GetMemberId()) {
		return fmt.Errorf("virtual_key: invalid member_id %q", m.GetMemberId())
	}
	if m.GetStatus() == Status_STATUS_UNSPECIFIED {
		return errors.New("virtual_key: status is required")
	}
	v := m.GetVerifier()
	if v == nil {
		return errors.New("virtual_key: verifier is required")
	}
	if v.GetAlgorithm() != VirtualKeyVerifier_ALGORITHM_HMAC_SHA256 {
		return fmt.Errorf("virtual_key: unsupported verifier algorithm %s", v.GetAlgorithm())
	}
	if v.GetVersion() == 0 {
		return errors.New("virtual_key: verifier.version must be >= 1")
	}
	if strings.TrimSpace(v.GetSecretName()) == "" {
		return errors.New("virtual_key: verifier.secret_name is required")
	}
	if len(v.GetDigest()) != 32 {
		return fmt.Errorf("virtual_key: verifier.digest length = %d, want 32 (HMAC-SHA256)", len(v.GetDigest()))
	}
	if err := validatePolicyList("virtual_key: rate_limit_policies", m.GetRateLimitPolicies(), "ratelimit/"); err != nil {
		return err
	}
	if m.LifetimeBudgetMicros != nil && *m.LifetimeBudgetMicros == 0 {
		return errors.New("virtual_key: lifetime_budget_micros must be > 0 when set")
	}
	return nil
}

// ValidateProviderPool enforces the ProviderPool contract in config.proto.
func ValidateProviderPool(m *ProviderPool) error {
	if m == nil {
		return errors.New("provider_pool: message is nil")
	}
	if err := validatePrefixedName(m.GetName(), "pool/"); err != nil {
		return fmt.Errorf("provider_pool: %w", err)
	}
	if len(m.GetTargets()) == 0 {
		return errors.New("provider_pool: at least one target is required")
	}
	if m.GetSelection() == TargetSelectionPolicy_TARGET_SELECTION_UNSPECIFIED {
		return errors.New("provider_pool: selection policy is required")
	}
	seenTargets := make(map[string]struct{}, len(m.GetTargets()))
	for i, t := range m.GetTargets() {
		if t == nil {
			return fmt.Errorf("provider_pool: targets[%d] is nil", i)
		}
		if !targetNamePattern.MatchString(t.GetName()) {
			return fmt.Errorf("provider_pool: targets[%d]: invalid target name %q", i, t.GetName())
		}
		if _, dup := seenTargets[t.GetName()]; dup {
			return fmt.Errorf("provider_pool: duplicate target name %q", t.GetName())
		}
		seenTargets[t.GetName()] = struct{}{}
		if strings.TrimSpace(t.GetCluster()) == "" {
			return fmt.Errorf("provider_pool: targets[%d]: cluster is required", i)
		}
		if strings.TrimSpace(t.GetCredentialSecret()) == "" {
			return fmt.Errorf("provider_pool: targets[%d]: credential_secret is required", i)
		}
		for j, mm := range t.GetModels() {
			if mm == nil || strings.TrimSpace(mm.GetRequestedModel()) == "" || strings.TrimSpace(mm.GetUpstreamModel()) == "" {
				return fmt.Errorf("provider_pool: targets[%d].models[%d]: requested_model and upstream_model are required", i, j)
			}
		}
	}
	if cd := m.GetCooldown(); cd != nil {
		if cd.GetDuration() == nil || cd.GetDuration().AsDuration() <= 0 {
			return errors.New("provider_pool: cooldown.duration must be > 0")
		}
		for i, code := range cd.GetStatusCodes() {
			if code < 100 || code > 599 {
				return fmt.Errorf("provider_pool: cooldown.status_codes[%d] = %d out of HTTP range", i, code)
			}
		}
	}
	return nil
}

func validateTargetRef(ref string) error {
	if !strings.HasPrefix(ref, "pool/") {
		return fmt.Errorf("target_ref %q must start with \"pool/\"", ref)
	}
	rest := strings.TrimPrefix(ref, "pool/")
	parts := strings.Split(rest, "/")
	switch len(parts) {
	case 1:
		if !resSegPattern.MatchString(parts[0]) {
			return fmt.Errorf("target_ref %q has invalid pool name", ref)
		}
		return nil
	case 3:
		if parts[1] != "target" || !resSegPattern.MatchString(parts[0]) || !targetNamePattern.MatchString(parts[2]) {
			return fmt.Errorf("target_ref %q must match \"pool/<pool>/target/<name>\"", ref)
		}
		return nil
	default:
		return fmt.Errorf("target_ref %q must match \"pool/<pool>\" or \"pool/<pool>/target/<name>\"", ref)
	}
}

// ValidateFallbackPolicy enforces the FallbackPolicy contract in config.proto.
func ValidateFallbackPolicy(m *FallbackPolicy) error {
	if m == nil {
		return errors.New("fallback_policy: message is nil")
	}
	if err := validatePrefixedName(m.GetName(), "fallback/"); err != nil {
		return fmt.Errorf("fallback_policy: %w", err)
	}
	if len(m.GetTriggers()) == 0 {
		return errors.New("fallback_policy: at least one trigger is required")
	}
	for i, tr := range m.GetTriggers() {
		if tr == FallbackTrigger_TRIGGER_UNSPECIFIED {
			return fmt.Errorf("fallback_policy: triggers[%d] cannot be TRIGGER_UNSPECIFIED", i)
		}
	}
	for i, ref := range m.GetTargetRefs() {
		if err := validateTargetRef(ref); err != nil {
			return fmt.Errorf("fallback_policy: target_refs[%d]: %w", i, err)
		}
	}
	if m.GetMaxAttempts() < 1 {
		return errors.New("fallback_policy: max_attempts must be >= 1")
	}
	var totalTimeout, perTryTimeout time.Duration
	if m.GetTotalTimeout() != nil {
		totalTimeout = m.GetTotalTimeout().AsDuration()
		if totalTimeout <= 0 {
			return errors.New("fallback_policy: total_timeout must be > 0 when set")
		}
	}
	if m.GetPerTryTimeout() != nil {
		perTryTimeout = m.GetPerTryTimeout().AsDuration()
		if perTryTimeout <= 0 {
			return errors.New("fallback_policy: per_try_timeout must be > 0 when set")
		}
	}
	if totalTimeout > 0 && perTryTimeout > totalTimeout {
		return errors.New("fallback_policy: per_try_timeout cannot exceed total_timeout")
	}
	if m.GetRespectRetryAfter() {
		if m.GetMaxRetryAfter() == nil || m.GetMaxRetryAfter().AsDuration() <= 0 {
			return errors.New("fallback_policy: max_retry_after must be > 0 when respect_retry_after is true")
		}
	}
	for i, code := range m.GetRetriableStatusCodes() {
		if code < 100 || code > 599 {
			return fmt.Errorf("fallback_policy: retriable_status_codes[%d] = %d out of HTTP range", i, code)
		}
	}
	return nil
}

// ValidateRateLimitPolicy enforces the RateLimitPolicy contract in config.proto.
func ValidateRateLimitPolicy(m *RateLimitPolicy) error {
	if m == nil {
		return errors.New("rate_limit_policy: message is nil")
	}
	if err := validatePrefixedName(m.GetName(), "ratelimit/"); err != nil {
		return fmt.Errorf("rate_limit_policy: %w", err)
	}
	if m.GetBackend() == RateLimitPolicy_BACKEND_UNSPECIFIED {
		return errors.New("rate_limit_policy: backend is required")
	}
	if m.GetFailureMode() == FailureMode_FAILURE_MODE_UNSPECIFIED {
		return errors.New("rate_limit_policy: failure_mode is required")
	}
	if m.Qpm == nil && m.Tpm == nil && m.Concurrency == nil {
		return errors.New("rate_limit_policy: at least one of qpm, tpm, or concurrency must be set")
	}
	if m.Qpm != nil && *m.Qpm == 0 {
		return errors.New("rate_limit_policy: qpm must be > 0 when set")
	}
	if m.Burst != nil {
		if m.Qpm == nil {
			return errors.New("rate_limit_policy: burst requires qpm to be set")
		}
		if *m.Burst == 0 {
			return errors.New("rate_limit_policy: burst must be > 0 when set")
		}
	}
	if m.Tpm != nil {
		if *m.Tpm == 0 {
			return errors.New("rate_limit_policy: tpm must be > 0 when set")
		}
		if m.GetEstimation() == TokenEstimationStrategy_ESTIMATION_UNSPECIFIED {
			return errors.New("rate_limit_policy: estimation is required when tpm is set")
		}
	}
	if m.Concurrency != nil && *m.Concurrency == 0 {
		return errors.New("rate_limit_policy: concurrency must be > 0 when set")
	}
	if m.GetOperationTimeout() != nil && m.GetOperationTimeout().AsDuration() <= 0 {
		return errors.New("rate_limit_policy: operation_timeout must be > 0 when set")
	}
	if err := ValidateModelMatch(m.GetModelMatch()); err != nil {
		return fmt.Errorf("rate_limit_policy: %w", err)
	}
	return nil
}

// ValidateQuotaPolicy enforces the QuotaPolicy contract in config.proto.
func ValidateQuotaPolicy(m *QuotaPolicy) error {
	if m == nil {
		return errors.New("quota_policy: message is nil")
	}
	if err := validatePrefixedName(m.GetName(), "quota/"); err != nil {
		return fmt.Errorf("quota_policy: %w", err)
	}
	if m.GetPeriod() == QuotaPolicy_PERIOD_UNSPECIFIED {
		return errors.New("quota_policy: period is required")
	}
	if tz := m.GetTimezone(); tz != "" {
		if _, err := time.LoadLocation(tz); err != nil {
			return fmt.Errorf("quota_policy: invalid timezone %q: %w", tz, err)
		}
	}
	switch m.GetUnit() {
	case QuotaPolicy_UNIT_TOKENS:
		if m.GetCurrency() != "" {
			return errors.New("quota_policy: currency must be empty for UNIT_TOKENS")
		}
	case QuotaPolicy_UNIT_MICROS:
		if !currencyPattern.MatchString(m.GetCurrency()) {
			return fmt.Errorf("quota_policy: currency %q must be a 3-letter ISO-4217 code for UNIT_MICROS", m.GetCurrency())
		}
	default:
		return errors.New("quota_policy: unit is required")
	}
	if m.GetHardLimit() == 0 {
		return errors.New("quota_policy: hard_limit must be > 0")
	}
	if m.SoftLimit != nil {
		if *m.SoftLimit == 0 || *m.SoftLimit > m.GetHardLimit() {
			return errors.New("quota_policy: soft_limit must be in 1..hard_limit")
		}
	}
	if m.GetMaxReservation() == 0 || m.GetMaxReservation() > m.GetHardLimit() {
		return errors.New("quota_policy: max_reservation must be in 1..hard_limit")
	}
	if m.GetFailureMode() == FailureMode_FAILURE_MODE_UNSPECIFIED {
		return errors.New("quota_policy: failure_mode is required")
	}
	if m.GetAllowBoundedOverdraftOnFailure() {
		if m.TotalOverdraftBudget == nil || *m.TotalOverdraftBudget == 0 {
			return errors.New("quota_policy: total_overdraft_budget must be > 0 when allow_bounded_overdraft_on_failure is true")
		}
	}
	return nil
}

// ValidateProviderClusterConfig enforces the ProviderClusterConfig contract in
// config.proto (attached under CDS Cluster.metadata.filter_metadata["go_voy.aigw"]).
func ValidateProviderClusterConfig(m *ProviderClusterConfig) error {
	if m == nil {
		return errors.New("provider_cluster_config: message is nil")
	}
	if !resSegPattern.MatchString(m.GetProvider()) {
		return fmt.Errorf("provider_cluster_config: invalid provider %q", m.GetProvider())
	}
	u, err := url.Parse(m.GetBaseUrl())
	if err != nil {
		return fmt.Errorf("provider_cluster_config: invalid base_url %q: %w", m.GetBaseUrl(), err)
	}
	if u.Scheme != "https" || u.Host == "" {
		return fmt.Errorf("provider_cluster_config: base_url %q must be an https origin", m.GetBaseUrl())
	}
	if u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("provider_cluster_config: base_url %q must be origin-only without path/query/userinfo", m.GetBaseUrl())
	}
	if m.GetApiStyle() == ApiStyle_API_STYLE_UNSPECIFIED {
		return errors.New("provider_cluster_config: api_style is required")
	}
	return nil
}

// ValidateAiRouteConfig enforces the AiRouteConfig contract in config.proto
// (attached under RDS Route.typed_per_filter_config["go_voy.filters.http.aigw"]).
func ValidateAiRouteConfig(m *AiRouteConfig) error {
	if m == nil {
		return errors.New("ai_route_config: message is nil")
	}
	if m.GetProviderPool() == "" && len(m.GetModelRoutes()) == 0 && m.GetFallbackPolicy() == "" {
		return errors.New("ai_route_config: at least one of provider_pool, model_routes, or fallback_policy is required")
	}
	if p := m.GetProviderPool(); p != "" {
		if err := validatePrefixedName(p, "pool/"); err != nil {
			return fmt.Errorf("ai_route_config: provider_pool: %w", err)
		}
	}
	if fb := m.GetFallbackPolicy(); fb != "" {
		if err := validatePrefixedName(fb, "fallback/"); err != nil {
			return fmt.Errorf("ai_route_config: fallback_policy: %w", err)
		}
	}
	if err := validatePolicyList("ai_route_config: rate_limit_policies", m.GetRateLimitPolicies(), "ratelimit/"); err != nil {
		return err
	}
	seenModels := make(map[string]struct{}, len(m.GetModelRoutes()))
	for i, mr := range m.GetModelRoutes() {
		if mr == nil || strings.TrimSpace(mr.GetModel()) == "" {
			return fmt.Errorf("ai_route_config: model_routes[%d]: model is required", i)
		}
		if _, dup := seenModels[mr.GetModel()]; dup {
			return fmt.Errorf("ai_route_config: duplicate model_routes entry %q", mr.GetModel())
		}
		seenModels[mr.GetModel()] = struct{}{}
		if mr.GetProviderPool() != "" {
			if err := validatePrefixedName(mr.GetProviderPool(), "pool/"); err != nil {
				return fmt.Errorf("ai_route_config: model_routes[%d].provider_pool: %w", i, err)
			}
		} else if m.GetProviderPool() == "" {
			return fmt.Errorf("ai_route_config: model_routes[%d]: provider_pool is required when default provider_pool is empty", i)
		}
	}
	return nil
}
