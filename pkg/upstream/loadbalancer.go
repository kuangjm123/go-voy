package upstream

import (
	"math/rand/v2"
	"strings"
	"sync/atomic"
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

// RoundRobin rotates through hosts.
type RoundRobin struct {
	next atomic.Uint64
}

// Name implements LoadBalancer.
func (*RoundRobin) Name() string { return "ROUND_ROBIN" }

// ChooseHost implements LoadBalancer.
func (r *RoundRobin) ChooseHost(hosts []*Host, _ *LBContext) *Host {
	if len(hosts) == 0 {
		return nil
	}
	n := r.next.Add(1) - 1
	return hosts[int(n%uint64(len(hosts)))]
}

// Random picks a uniformly random host.
type Random struct{}

// Name implements LoadBalancer.
func (*Random) Name() string { return "RANDOM" }

// ChooseHost implements LoadBalancer.
func (*Random) ChooseHost(hosts []*Host, _ *LBContext) *Host {
	if len(hosts) == 0 {
		return nil
	}
	return hosts[rand.IntN(len(hosts))]
}

// LeastRequest samples two hosts and picks the one with fewer active
// requests, following Envoy's power-of-two-choices default.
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
	if b.ActiveRequests() < a.ActiveRequests() {
		return b
	}
	return a
}

// NewLoadBalancer maps the config enum to an implementation.
func NewLoadBalancer(policy string) LoadBalancer {
	switch strings.ToUpper(policy) {
	case "LEAST_REQUEST":
		return &LeastRequest{}
	case "RANDOM":
		return &Random{}
	default:
		return &RoundRobin{}
	}
}
