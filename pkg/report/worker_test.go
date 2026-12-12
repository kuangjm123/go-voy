package report

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/stats"
)

func TestBatchWorkerRetryableAndPermanentRejection(t *testing.T) {
	dir := t.TempDir()
	ob, err := OpenOutbox(dir, OutboxConfig{MaxBytes: 1024 * 1024, MaxItems: 100})
	if err != nil {
		t.Fatal(err)
	}

	reg := stats.NewRegistry()
	var mu sync.Mutex
	attempts := 0
	var delivered []string

	sender := func(_ context.Context, recs []OutboxRecord) (*aigwv1.Ack, error) {
		mu.Lock()
		defer mu.Unlock()
		attempts++
		if attempts == 1 {
			// ev-1 accepted, ev-2 permanent reject, ev-3 retryable reject.
			return &aigwv1.Ack{
				Accepted: 1,
				Rejected: []*aigwv1.Rejection{
					{EventId: "ev-2", Reason: "bad_format", Retryable: false},
					{EventId: "ev-3", Reason: "db_busy", Retryable: true},
				},
			}, nil
		}
		if attempts == 2 {
			// Transient RPC error: ev-3 remains in outbox.
			return nil, errors.New("unavailable")
		}
		for _, r := range recs {
			delivered = append(delivered, r.EventID)
		}
		return &aigwv1.Ack{Accepted: uint32(len(recs))}, nil
	}

	w := newBatchWorker(workerConfig{
		Channel:        "billing",
		BatchSize:      3,
		FlushInterval:  20 * time.Millisecond,
		RequestTimeout: time.Second,
	}, ob, sender, newChannelMetrics(reg, "billing"))

	for _, id := range []string{"ev-1", "ev-2", "ev-3"} {
		if err := w.enqueue(id, []byte(id)); err != nil {
			t.Fatal(err)
		}
	}

	// Wait for first attempt + retryable second/third attempt.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if w.status().QueueDepth == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if st := w.status(); st.QueueDepth != 0 || st.PermanentRejected != 1 || st.RetryTotal < 2 {
		t.Fatalf("unexpected worker status: %+v", st)
	}
	mu.Lock()
	if len(delivered) != 1 || delivered[0] != "ev-3" {
		t.Fatalf("expected only ev-3 retried and delivered, got %v", delivered)
	}
	mu.Unlock()

	if err := w.close(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
}
