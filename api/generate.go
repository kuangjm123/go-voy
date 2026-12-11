// Package api holds the AI Gateway protocol definitions and the single code
// generation directive for them.
//
// Regenerate after editing any .proto under api/:
//
//	go generate ./api/...
//
// The directive delegates to tools/gen, which runs buf from the module root so
// that `out: .` in buf.gen.yaml resolves correctly regardless of the caller's
// working directory.
package api

//go:generate go run go-voy/tools/gen
