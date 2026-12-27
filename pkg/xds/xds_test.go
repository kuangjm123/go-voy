package xds

import "testing"

func TestXXHash64KnownVectors(t *testing.T) {
	// Official xxHash64 (seed=0) test vectors.
	cases := []struct {
		in   string
		want uint64
	}{
		{"", 0xef46db3751d8e999},
		{"a", 0xd24ec4f1a98c6e5b},
		{"abc", 0x44bc2cf5ad770999},
		{"message digest", 0x066ed728fceeb3be},
		{"abcdefghijklmnopqrstuvwxyz", 0xcfe1f278fa89835c},
		{"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789", 0xaaa46907d3047814},
	}
	for _, tc := range cases {
		if got := XXHash64([]byte(tc.in)); got != tc.want {
			t.Errorf("XXHash64(%q) = %#x, want %#x", tc.in, got, tc.want)
		}
	}
}

func TestDiagnosticsRoundTrip(t *testing.T) {
	in := []Diagnostic{
		{Key: "route/default/api/chat", Error: "invalid regex"},
		{Key: "vk/vk_12345678", Warn: "policy missing"},
	}
	raw := MarshalDiagnostics(in)
	out := ParseDiagnostics(raw)
	if len(out) != 2 || out[0] != in[0] || out[1] != in[1] {
		t.Fatalf("roundtrip mismatch: got %+v, want %+v", out, in)
	}
	if !HasDiagnosticErrors(out) {
		t.Fatalf("expected HasDiagnosticErrors=true")
	}
	if HasDiagnosticErrors([]Diagnostic{{Key: "vk/1", Warn: "only warn"}}) {
		t.Fatalf("expected HasDiagnosticErrors=false for warning-only")
	}
}
