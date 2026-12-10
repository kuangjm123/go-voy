package upstream

import "testing"

func TestLoadBalancers(t *testing.T) {
	hosts := []*Host{{Address: "a"}, {Address: "b"}, {Address: "c"}}

	rr := &RoundRobin{}
	seen := map[string]int{}
	for i := 0; i < 6; i++ {
		h := rr.ChooseHost(hosts, nil)
		if h == nil {
			t.Fatal("round robin returned nil")
		}
		seen[h.Address]++
	}
	for _, address := range []string{"a", "b", "c"} {
		if seen[address] != 2 {
			t.Fatalf("round robin distribution = %v", seen)
		}
	}

	random := &Random{}
	for i := 0; i < 20; i++ {
		if random.ChooseHost(hosts, nil) == nil {
			t.Fatal("random returned nil")
		}
	}

	hosts[0].active.Store(10)
	hosts[1].active.Store(0)
	least := &LeastRequest{}
	for i := 0; i < 20; i++ {
		h := least.ChooseHost(hosts[:2], nil)
		if h == hosts[0] {
			t.Fatal("least request picked the busier host")
		}
	}
}
