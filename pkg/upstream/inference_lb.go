package upstream

import (
	"hash/fnv"
	"math"
	"sort"
	"strconv"
	"strings"
)

const (
	defaultBoundedLoadFactor = 1.25
	defaultMinLoadCap        = int64(4)
	defaultKVOverflowPct     = int64(90)
)

// PrefixAffinityLB implements KV-Cache Prefix-Affinity Load Balancing using
// Highest Random Weight (Rendezvous) consistent hashing combined with
// bounded-load and GPU KV-cache pressure spillover for self-hosted LLM
// inference engines (vLLM / SGLang / TGI).
type PrefixAffinityLB struct {
	LoadFactor    float64 // max multiplier over cluster average load before spilling over (default 1.25)
	MinLoadCap    int64   // floor on bounded-load cap so low-traffic clusters keep strong affinity (default 4)
	KVOverflowPct int64   // GPU KV-cache usage % at/above which a host spills over (default 90)
}

// NewPrefixAffinityLB creates a PrefixAffinityLB with production defaults.
func NewPrefixAffinityLB() *PrefixAffinityLB {
	return &PrefixAffinityLB{
		LoadFactor:    defaultBoundedLoadFactor,
		MinLoadCap:    defaultMinLoadCap,
		KVOverflowPct: defaultKVOverflowPct,
	}
}

// Name implements LoadBalancer.
func (*PrefixAffinityLB) Name() string { return "PREFIX_AFFINITY" }

// ChooseHost selects the highest-affinity healthy host for ctx.HashKey that
// has headroom under both the bounded-load cap and GPU KV-cache pressure limit.
// When HashKey is 0 or all hosts are saturated, it selects the least-loaded host.
func (lb *PrefixAffinityLB) ChooseHost(hosts []*Host, ctx *LBContext) *Host {
	switch len(hosts) {
	case 0:
		return nil
	case 1:
		return hosts[0]
	}

	loadFactor := lb.LoadFactor
	if loadFactor <= 1.0 {
		loadFactor = defaultBoundedLoadFactor
	}
	minCap := lb.MinLoadCap
	if minCap <= 0 {
		minCap = defaultMinLoadCap
	}
	kvLimit := lb.KVOverflowPct
	if kvLimit <= 0 || kvLimit > 100 {
		kvLimit = defaultKVOverflowPct
	}

	var hashKey uint64
	attempt := 1
	if ctx != nil {
		hashKey = ctx.HashKey
		if ctx.Attempt > 1 {
			attempt = ctx.Attempt
		}
	}

	// If no prompt prefix hash is present, route by lowest effective load (active + queue).
	if hashKey == 0 {
		return pickLeastLoadedHost(hosts, kvLimit)
	}

	// Compute bounded-load ceiling across all healthy hosts.
	var totalLoad int64
	for _, h := range hosts {
		totalLoad += h.EffectiveLoad()
	}
	avgLoad := float64(totalLoad+1) / float64(len(hosts))
	loadCap := int64(math.Ceil(avgLoad * loadFactor))
	if loadCap < minCap {
		loadCap = minCap
	}

	// Rank hosts by weighted Rendezvous (HRW) score so the same prefix hash
	// deterministically prefers the same GPU replica with minimal disruption
	// when endpoints scale up or down.
	type rankedHost struct {
		host  *Host
		score float64
	}
	ranked := make([]rankedHost, len(hosts))
	for i, h := range hosts {
		ranked[i] = rankedHost{
			host:  h,
			score: hrwScore(hashKey, h.Address, hostWeight(h)),
		}
	}
	sort.Slice(ranked, func(i, j int) bool {
		if ranked[i].score != ranked[j].score {
			return ranked[i].score > ranked[j].score
		}
		return ranked[i].host.Address < ranked[j].host.Address
	})

	// On retry attempts (attempt > 1), shift preference so failover hits the next replica.
	startOffset := (attempt - 1) % len(ranked)
	for i := 0; i < len(ranked); i++ {
		cand := ranked[(startOffset+i)%len(ranked)].host
		if cand.EffectiveLoad() < loadCap && cand.KVCacheUsagePct() < kvLimit {
			return cand
		}
	}

	// All hosts are above cap or KV-cache limit: fall back to least-loaded host.
	return pickLeastLoadedHost(hosts, kvLimit)
}

func pickLeastLoadedHost(hosts []*Host, kvLimit int64) *Host {
	best := hosts[0]
	bestOverKV := best.KVCacheUsagePct() >= kvLimit
	for _, h := range hosts[1:] {
		hOverKV := h.KVCacheUsagePct() >= kvLimit
		if bestOverKV && !hOverKV {
			best = h
			bestOverKV = false
			continue
		}
		if !bestOverKV && hOverKV {
			continue
		}
		// Compare effectiveLoad_h / weight_h < effectiveLoad_best / weight_best.
		if h.EffectiveLoad()*hostWeight(best) < best.EffectiveLoad()*hostWeight(h) {
			best = h
		}
	}
	return best
}

// hrwScore computes a weighted Rendezvous score in (0, +inf) using splitmix64.
// Using -weight / ln(u) gives exact weighted consistent hashing (exponential race).
func hrwScore(key uint64, addr string, weight int64) float64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(addr))
	mixed := splitmix64(key ^ h.Sum64())
	// Map mixed to (0, 1) excluding 0 and 1.
	u := (float64(mixed>>11) + 0.5) / float64(uint64(1)<<53)
	if weight <= 0 {
		weight = 1
	}
	return -float64(weight) / math.Log(u)
}

func splitmix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// ParseInferenceMetrics extracts waiting queue depth and KV-cache utilization %
// (0..100) from Prometheus /metrics text exposed by vLLM or SGLang pods.
func ParseInferenceMetrics(promText string) (queueDepth int64, kvCachePct int64) {
	var waitingSum float64
	var kvMax float64
	for _, rawLine := range strings.Split(promText, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		var metricName, rest string
		if openIdx := strings.IndexByte(line, '{'); openIdx >= 0 {
			closeIdx := strings.IndexByte(line[openIdx:], '}')
			if closeIdx < 0 {
				continue
			}
			metricName = strings.TrimSpace(line[:openIdx])
			rest = strings.TrimSpace(line[openIdx+closeIdx+1:])
		} else {
			sp := strings.IndexAny(line, " \t")
			if sp < 0 {
				continue
			}
			metricName = line[:sp]
			rest = strings.TrimSpace(line[sp+1:])
		}
		valFields := strings.Fields(rest)
		if len(valFields) == 0 {
			continue
		}
		val, err := strconv.ParseFloat(valFields[0], 64)
		if err != nil || math.IsNaN(val) || math.IsInf(val, 0) {
			continue
		}
		switch metricName {
		case "vllm:num_requests_waiting", "sglang:num_queue_reqs", "tgi_queue_size":
			waitingSum += val
		case "vllm:gpu_cache_usage_perc", "sglang:token_usage":
			pct := val
			if pct <= 1.0 {
				pct *= 100.0
			}
			if pct > kvMax {
				kvMax = pct
			}
		}
	}
	if waitingSum > 0 {
		queueDepth = int64(math.Round(waitingSum))
	}
	if kvMax > 0 {
		kvCachePct = int64(math.Round(kvMax))
		if kvCachePct > 100 {
			kvCachePct = 100
		}
	}
	return queueDepth, kvCachePct
}
