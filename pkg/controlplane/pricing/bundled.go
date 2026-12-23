package pricing

import (
	"bytes"
	"compress/gzip"
	_ "embed"
	"io"
	"time"
)

//go:embed data/models_dev_api.json.gz
var bundledSnapshotGZ []byte

// BundledAt records the build-time generation timestamp of the embedded snapshot.
var BundledAt = time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)

// decodeBundledSnapshot inflates the embedded gzipped models.dev snapshot into memory.
// Callers should parse it immediately and let the returned slice be garbage-collected.
func decodeBundledSnapshot() ([]byte, error) {
	r, err := gzip.NewReader(bytes.NewReader(bundledSnapshotGZ))
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return io.ReadAll(r)
}
