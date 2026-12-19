package upstream

import (
	"math/rand/v2"
	"strings"
	"sync"
)

// LBContext carries request information that a load balancer may use.
type LBContext struct {
	HashKey  uint64
	Metadata map[string]string
	Attempt  int
}

// LoadBalancer selects a host from a healthy host list.
type LoadBalancer interface {
	Name() string
	ChooseHost(hosts []*Host, ctx *LBContext) *Host
}

// RoundRobin rotates through hosts honoring Host.Weight via Smooth Weighted
// Round-Robin when weights differ, and fast modular rotation when equal.
type RoundRobin struct {
	mu      sync.Mutex
	next    uint64
	current map[string]int64
}

// Name implements LoadBalancer.
func (*RoundRobin) Name() string { return "ROUND_ROBIN" }

// ChooseHost implements LoadBalancer.
func (r *RoundRobin) ChooseHost(hosts []*Host, _ *LBContext) *Host {
	if len(hosts) == 0 {
		return nil
	}
	if len(hosts) == 1 {
		return hosts[0]
	}
	allEqual := true
	firstW := hostWeight(hosts[0])
	for _, h := range hosts[1:] {
		if hostWeight(h) != firstW {
			allEqual = false
			break
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if allEqual {
		idx := int(r.next % uint64(len(hosts)))
		r.next++
		return hosts[idx]
	}
	if r.current == nil {
		r.current = make(map[string]int64, len(hosts))
	}
	var totalWeight int64
	bestIdx := 0
	var bestCur int64
	for i, h := range hosts {
		w := hostWeight(h)
		totalWeight += w
		cur := r.current[h.Address] + w
		r.current[h.Address] = cur
		if i == 0 || cur > bestCur {
			bestCur = cur
			bestIdx = i
		}
	}
	r.current[hosts[bestIdx].Address] -= totalWeight
	return hosts[bestIdx]
}

// Random picks a weighted random host.
type Random struct{}

// Name implements LoadBalancer.
func (*Random) Name() string { return "RANDOM" }

// ChooseHost implements LoadBalancer.
func (*Random) ChooseHost(hosts []*Host, _ *LBContext) *Host {
	if len(hosts) == 0 {
		return nil
	}
	if len(hosts) == 1 {
		return hosts[0]
	}
	var total int64
	for _, h := range hosts {
		total += hostWeight(h)
	}
	pick := rand.Int64N(total)
	var acc int64
	for _, h := range hosts {
		acc += hostWeight(h)
		if pick < acc {
			return h
		}
	}
	return hosts[len(hosts)-1]
}

// LeastRequest samples two hosts and picks the one with lower weight-normalized
// active requests (active / weight), following Envoy's P2C weighted algorithm.
type LeastRequest struct{}

// Name implements LoadBalancer.
func (*LeastRequest) Name() string { return "LEAST_REQUEST" }

// ChooseHost implements LoadBalancer.
func (*LeastRequest) ChooseHost(hosts []*Host, _ *LBContext) *Host {
	switch len(hosts) {
	case 0:
		return nil
	case 1:
		return hosts[0]
	}
	i := rand.IntN(len(hosts))
	j := rand.IntN(len(hosts) - 1)
	if j >= i {
		j++
	}
	a, b := hosts[i], hosts[j]
	// Compare active_b / weight_b < active_a / weight_a using exact int64 cross-multiplication.
	if b.ActiveRequests()*hostWeight(a) < a.ActiveRequests()*hostWeight(b) {
		return b
	}
	return a
}

func hostWeight(h *Host) int64 {
	if h == nil || h.Weight == 0 {
		return 1
	}
	return int64(h.Weight)
}

// NewLoadBalancer maps the config enum to an implementation.
func NewLoadBalancer(policy string) LoadBalancer {
	switch strings.ToUpper(policy) {
	case "LEAST_REQUEST":
		return &LeastRequest{}
	case "RANDOM":
		return &Random{}
	case "PREFIX_AFFINITY", "KV_CACHE_AFFINITY":
		return NewPrefixAffinityLB()
	default:
		return &RoundRobin{}
	}
}
