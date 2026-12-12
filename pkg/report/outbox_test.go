package report

import (
	"os"
	"path/filepath"
	"testing"
)

func TestFileOutboxPersistenceCompactAndDropOldest(t *testing.T) {
	dir := t.TempDir()
	ob, err := OpenOutbox(dir, OutboxConfig{
		MaxBytes:    1024,
		MaxItems:    3,
		SyncOnWrite: true,
	})
	if err != nil {
		t.Fatalf("OpenOutbox: %v", err)
	}

	// Enqueue 4 items with MaxItems=3 -> oldest ("ev-1") evicted with dropped=true.
	for _, ev := range []struct {
		id      string
		payload string
	}{
		{"ev-1", "one"},
		{"ev-2", "two"},
		{"ev-3", "three"},
		{"ev-4", "four"},
	} {
		dropped, err := ob.Enqueue(ev.id, []byte(ev.payload))
		if err != nil {
			t.Fatalf("Enqueue %s: %v", ev.id, err)
		}
		if ev.id == "ev-4" && !dropped {
			t.Fatal("expected dropped=true when exceeding MaxItems=3")
		}
	}

	// Commit ev-2 and ev-4, leaving ev-3 pending.
	if err := ob.Commit(map[string]struct{}{"ev-2": {}, "ev-4": {}}); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	_ = ob.Close()

	// Append partial garbage to simulate crash mid-write.
	walPath := filepath.Join(dir, walFileName)
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write([]byte{0xde, 0xad, 0xbe, 0xef, 0x00, 0x01})
	_ = f.Close()

	// Re-open -> partial frame truncated, only ev-3 recovered.
	ob2, err := OpenOutbox(dir, OutboxConfig{MaxBytes: 1024, MaxItems: 3})
	if err != nil {
		t.Fatalf("re-open outbox: %v", err)
	}
	defer ob2.Close()

	batch := ob2.PeekBatch(10, 0)
	if len(batch) != 1 || batch[0].EventID != "ev-3" || string(batch[0].Payload) != "three" {
		t.Fatalf("recovered batch = %+v, want [ev-3]", batch)
	}

	// Commit ev-3 -> triggers compaction, depth becomes 0.
	if err := ob2.Commit(map[string]struct{}{"ev-3": {}}); err != nil {
		t.Fatalf("Commit ev-3: %v", err)
	}
	if st := ob2.Stats(); st.Depth != 0 {
		t.Fatalf("stats depth after full commit = %d, want 0", st.Depth)
	}
}
