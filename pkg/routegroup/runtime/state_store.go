// Package runtime implements the L3 routing runtime and fault-tolerance engine:
// candidate pool orchestration, Turn-level rules & classifier, session affinity,
// semantic failure classification/rest/sink/patience, two-level concurrency lanes,
// streaming TTFT failover, Advisor Gate review, Live Trace ring, Dry-Run, and Replay.
package runtime

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"time"
)

// SharedKV is an optional distributed state store (e.g., Redis) for multi-replica
// sharing of rests, concurrency lanes, session affinity, and turn rules.
// When nil, all components seamlessly operate in-memory with optional atomic JSON persistence.
type SharedKV interface {
	Get(ctx context.Context, key string) (string, bool, error)
	Set(ctx context.Context, key, val string, ttl time.Duration) error
	Delete(ctx context.Context, key string) error
	AcquireLane(ctx context.Context, laneKey string, limit int, ttl time.Duration) (token string, ok bool, err error)
	ReleaseLane(ctx context.Context, laneKey, token string) error
}

// writeJSONAtomic writes v atomically to path (temp file + rename).
func writeJSONAtomic(dst string, v any) error {
	if dst == "" {
		return nil
	}
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(dst)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".rg-state-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, dst); err != nil {
		_ = os.Remove(dst)
		if err2 := os.Rename(tmpName, dst); err2 != nil {
			_ = os.Remove(tmpName)
			return err2
		}
	}
	return nil
}

func readJSONFile(src string, dst any) error {
	if src == "" {
		return os.ErrNotExist
	}
	raw, err := os.ReadFile(src)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, dst)
}
