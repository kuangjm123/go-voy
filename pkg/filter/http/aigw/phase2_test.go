package aigwfilter

import (
	"testing"

	"go-voy/pkg/aigw"
	"go-voy/pkg/policy/redistest"
)

func TestPhase2ModelMatchSharedBucketAndPerModelIsolation(t *testing.T) {
	rs := redistest.New(t)
	tpmShared := uint64(3000)
	tpmPerModel := uint64(3000)
	rlPols := map[string]*aigw.RateLimitPolicy{
		"ratelimit/frontier_shared": {
			Name: "ratelimit/frontier_shared", TPM: &tpmShared, Estimation: aigw.EstimationCharsDiv4,
			FailureMode: aigw.FailClosed, Backend: aigw.BackendRedis, EnforcementMode: aigw.EnforcementEnforce,
			ModelMatch: &aigw.ModelMatch{Models: []string{"gpt-4o", "o3"}, BucketName: "frontier"},
		},
		"ratelimit/per_model": {
			Name: "ratelimit/per_model", TPM: &tpmPerModel, Estimation: aigw.EstimationCharsDiv4,
			FailureMode: aigw.FailClosed, Backend: aigw.BackendRedis, EnforcementMode: aigw.EnforcementEnforce,
			ModelMatch: &aigw.ModelMatch{PerModel: true},
		},
	}
	teams := map[string]*aigw.Team{
		"team_a": {
			Name: "team/team_a", TeamID: "team_a", Status: aigw.StatusActive, Priority: aigw.PriorityP1Normal,
			RateLimitPolicies: []string{"ratelimit/frontier_shared"},
		},
	}
	fac, tok := buildPhase1TestEnv(t, rs, teams, rlPols, nil, []string{"ratelimit/per_model"}, nil, nil)

	// 1. Request for gpt-4o with max_tokens=2000 -> reserves ~2015 tokens in BOTH frontier shared bucket & per_model gpt-4o bucket!
	ctx1, flt1 := runFilterReq(fac, tok, `{"model":"gpt-4o","max_tokens":2000,"messages":[{"role":"user","content":"hi"}]}`)
	if ctx1.Response != nil {
		t.Fatalf("req1 (gpt-4o) expected pass, got %+v", ctx1.Response)
	}

	// 2. Request for o3 with max_tokens=2000 -> shares Team "frontier" bucket with gpt-4o (2015+2015 > 3000) -> 429 tpm_limit_exceeded!
	ctx2, flt2 := runFilterReq(fac, tok, `{"model":"o3","max_tokens":2000,"messages":[{"role":"user","content":"hi"}]}`)
	defer flt2.OnDestroy()
	if ctx2.Response == nil || ctx2.Response.StatusCode != 429 {
		t.Fatalf("req2 (o3) expected 429 from shared frontier bucket, got %+v", ctx2.Response)
	}

	// 3. Request for deepseek-chat with max_tokens=2000 -> skips frontier_shared (not in models), gets its OWN per_model bucket -> ALLOWED!
	ctx3, flt3 := runFilterReq(fac, tok, `{"model":"deepseek-chat","max_tokens":2000,"messages":[{"role":"user","content":"hi"}]}`)
	defer flt3.OnDestroy()
	if ctx3.Response != nil {
		t.Fatalf("req3 (deepseek-chat) expected allowed (skips frontier, separate per_model bucket), got %+v", ctx3.Response)
	}

	// 4. Second deepseek-chat with max_tokens=2000 -> hits deepseek-chat's own per_model bucket (2015+2015 > 3000) -> 429!
	ctx4, flt4 := runFilterReq(fac, tok, `{"model":"deepseek-chat","max_tokens":2000,"messages":[{"role":"user","content":"hi"}]}`)
	defer flt4.OnDestroy()
	if ctx4.Response == nil || ctx4.Response.StatusCode != 429 {
		t.Fatalf("req4 (deepseek-chat) expected 429 from per_model bucket, got %+v", ctx4.Response)
	}

	flt1.OnDestroy()
}
