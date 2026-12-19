package upstream

import (
	"testing"

	"go-voy/pkg/aigw"
	"go-voy/pkg/stats"
)

func TestPrefixAffinityLBStickyQueueAndKVCacheSpillover(t *testing.T) {
	lb := NewLoadBalancer("KV_CACHE_AFFINITY")
	if lb.Name() != "PREFIX_AFFINITY" {
		t.Fatalf("expected PREFIX_AFFINITY, got %s", lb.Name())
	}

	sc := stats.NewRegistry().Scope("test.")
	hosts := []*Host{
		newHost("10.0.0.1:8000", "gpu-1", 8000, 1, nil, PoolConfig{}, sc),
		newHost("10.0.0.2:8000", "gpu-2", 8000, 1, nil, PoolConfig{}, sc),
		newHost("10.0.0.3:8000", "gpu-3", 8000, 1, nil, PoolConfig{}, sc),
	}

	// Same long shared system prompt prefix -> identical PrefixHash across multi-turn requests
	longSys := "You are an enterprise SRE assistant with deep Kubernetes, Envoy, and vLLM knowledge. Always respond concisely with runnable commands and structured diagnostics. " +
		"Follow company compliance guidelines strictly and never leak internal credentials. Keep answers deterministic and cite exact metric names."
	turn1 := []byte(`{"model":"llama-3-70b","messages":[{"role":"system","content":"` + longSys + `"},{"role":"user","content":"Check pod latency"}]}`)
	turn2 := []byte(`{"model":"llama-3-70b","messages":[{"role":"system","content":"` + longSys + `"},{"role":"user","content":"Check pod latency"},{"role":"assistant","content":"Checking..."},{"role":"user","content":"Now check GPU memory"}]}`)
	otherSys := []byte(`{"model":"llama-3-70b","messages":[{"role":"system","content":"You are a SQL data analyst."},{"role":"user","content":"Write a query"}]}`)

	h1 := aigw.ExtractPromptPrefixHash(turn1, 256)
	h2 := aigw.ExtractPromptPrefixHash(turn2, 256)
	h3 := aigw.ExtractPromptPrefixHash(otherSys, 256)
	if h1 == 0 || h1 != h2 {
		t.Fatalf("expected identical non-zero prefix hash for shared prefix, got h1=%d h2=%d", h1, h2)
	}
	if h1 == h3 {
		t.Fatalf("expected distinct prefix hash for different system prompt")
	}

	// 1. Sticky routing to primary GPU pod
	primary := lb.ChooseHost(hosts, &LBContext{HashKey: h1, Attempt: 1})
	if primary == nil {
		t.Fatalf("expected primary host")
	}
	for i := 0; i < 10; i++ {
		got := lb.ChooseHost(hosts, &LBContext{HashKey: h1, Attempt: 1})
		if got != primary {
			t.Fatalf("expected sticky routing to %s, got %s", primary.Address, got.Address)
		}
	}

	// 2. Retry attempt (Attempt=2) shifts to secondary replica
	retryHost := lb.ChooseHost(hosts, &LBContext{HashKey: h1, Attempt: 2})
	if retryHost == nil || retryHost == primary {
		t.Fatalf("expected attempt 2 to choose different replica from %s, got %v", primary.Address, retryHost)
	}

	// 3. Queue-depth spillover when primary GPU pod is overloaded
	primary.SetQueueDepth(20)
	spilled := lb.ChooseHost(hosts, &LBContext{HashKey: h1, Attempt: 1})
	if spilled == nil || spilled == primary {
		t.Fatalf("expected queue-depth spillover off %s, got %v", primary.Address, spilled)
	}
	primary.SetQueueDepth(0)

	// 4. KV-cache pressure spillover when primary GPU pod exceeds 90% KV-cache usage
	primary.SetKVCacheUsagePct(95)
	kvSpilled := lb.ChooseHost(hosts, &LBContext{HashKey: h1, Attempt: 1})
	if kvSpilled == nil || kvSpilled == primary {
		t.Fatalf("expected KV-cache pressure spillover off %s, got %v", primary.Address, kvSpilled)
	}
}

func TestParseInferenceMetricsVLLMAndSGLang(t *testing.T) {
	vllmMetrics := `
# HELP vllm:num_requests_waiting Number of requests waiting to be processed.
# TYPE vllm:num_requests_waiting gauge
vllm:num_requests_waiting{model_name="llama-3"} 7.0
# HELP vllm:gpu_cache_usage_perc GPU KV-cache usage.
vllm:gpu_cache_usage_perc{model_name="llama-3"} 0.84
`
	q, kv := ParseInferenceMetrics(vllmMetrics)
	if q != 7 || kv != 84 {
		t.Fatalf("expected vLLM q=7 kv=84, got q=%d kv=%d", q, kv)
	}

	sglangMetrics := `
sglang:num_queue_reqs{tp="0"} 3
sglang:num_queue_reqs{tp="1"} 2
sglang:token_usage{tp="0"} 0.92
`
	q2, kv2 := ParseInferenceMetrics(sglangMetrics)
	if q2 != 5 || kv2 != 92 {
		t.Fatalf("expected SGLang q=5 kv=92, got q=%d kv=%d", q2, kv2)
	}
}
