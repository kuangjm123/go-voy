package report

import (
	"context"
	"errors"
	"log"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	aigwv1 "go-voy/api/aigw/v1"
)

const (
	defaultMaxBatchBytes = 4 * 1024 * 1024
	minBackoff           = 200 * time.Millisecond
	maxBackoff           = 30 * time.Second
)

// BatchSender transmits a slice of raw serialized proto records and returns the
// control-plane Ack.
type BatchSender func(ctx context.Context, records []OutboxRecord) (*aigwv1.Ack, error)

type workerConfig struct {
	Channel        string
	BatchSize      int
	FlushInterval  time.Duration
	RequestTimeout time.Duration
	WarnOnDrop     bool
}

type batchWorker struct {
	cfg     workerConfig
	outbox  *FileOutbox
	sender  BatchSender
	metrics *channelMetrics

	notifyCh chan struct{}
	flushCh  chan chan error
	stopCh   chan struct{}
	doneCh   chan struct{}

	mu                sync.Mutex
	closed            bool
	droppedTotal      atomic.Uint64
	retryTotal        atomic.Uint64
	permanentRejected atomic.Uint64
}

func newBatchWorker(cfg workerConfig, outbox *FileOutbox, sender BatchSender, metrics *channelMetrics) *batchWorker {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = time.Second
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 5 * time.Second
	}
	w := &batchWorker{
		cfg:      cfg,
		outbox:   outbox,
		sender:   sender,
		metrics:  metrics,
		notifyCh: make(chan struct{}, 1),
		flushCh:  make(chan chan error, 4),
		stopCh:   make(chan struct{}),
		doneCh:   make(chan struct{}),
	}
	w.refreshGauge()
	go w.loop()
	return w
}

func (w *batchWorker) enqueue(eventID string, payload []byte) error {
	w.mu.Lock()
	closed := w.closed
	w.mu.Unlock()
	if closed {
		return errors.New("reporter is closed")
	}
	dropped, err := w.outbox.Enqueue(eventID, payload)
	if dropped {
		w.droppedTotal.Add(1)
		if w.metrics != nil {
			w.metrics.dropped.Inc()
		}
		if w.cfg.WarnOnDrop {
			log.Printf("report[%s]: outbox full, dropped oldest event", w.cfg.Channel)
		}
	}
	w.refreshGauge()
	if err != nil {
		return err
	}
	if st := w.outbox.Stats(); st.Depth >= w.cfg.BatchSize {
		select {
		case w.notifyCh <- struct{}{}:
		default:
		}
	}
	return nil
}

func (w *batchWorker) loop() {
	defer close(w.doneCh)
	ticker := time.NewTicker(w.cfg.FlushInterval)
	defer ticker.Stop()

	backoff := minBackoff
	for {
		select {
		case <-w.stopCh:
			return
		case ch := <-w.flushCh:
			ch <- w.drainOnce(context.Background())
		case <-w.notifyCh:
			if w.sendPending(context.Background()) {
				backoff = minBackoff
			}
		case <-ticker.C:
			if ok := w.sendPending(context.Background()); ok {
				backoff = minBackoff
			} else if w.outbox.Stats().Depth > 0 {
				wait := jitterDuration(backoff)
				if backoff < maxBackoff {
					backoff *= 2
					if backoff > maxBackoff {
						backoff = maxBackoff
					}
				}
				timer := time.NewTimer(wait)
				select {
				case <-w.stopCh:
					timer.Stop()
					return
				case ch := <-w.flushCh:
					timer.Stop()
					ch <- w.drainOnce(context.Background())
				case <-timer.C:
				}
			}
		}
	}
}

func (w *batchWorker) sendPending(ctx context.Context) bool {
	batch := w.outbox.PeekBatch(w.cfg.BatchSize, defaultMaxBatchBytes)
	if len(batch) == 0 {
		w.refreshGauge()
		return true
	}

	reqCtx, cancel := context.WithTimeout(ctx, w.cfg.RequestTimeout)
	defer cancel()
	ack, err := w.sender(reqCtx, batch)
	if err != nil {
		w.retryTotal.Add(1)
		if w.metrics != nil {
			w.metrics.retry.Inc()
		}
		w.refreshGauge()
		return false
	}

	retryableIDs := make(map[string]struct{})
	if ack != nil {
		for _, rej := range ack.GetRejected() {
			if rej.GetRetryable() {
				retryableIDs[rej.GetEventId()] = struct{}{}
			} else {
				w.permanentRejected.Add(1)
				if w.metrics != nil {
					w.metrics.rejectedPermanent.Inc()
				}
			}
		}
	}

	commitIDs := make(map[string]struct{}, len(batch))
	for _, rec := range batch {
		if _, keep := retryableIDs[rec.EventID]; !keep {
			commitIDs[rec.EventID] = struct{}{}
		}
	}
	if len(commitIDs) > 0 {
		_ = w.outbox.Commit(commitIDs)
	}
	if len(retryableIDs) > 0 {
		w.retryTotal.Add(1)
		if w.metrics != nil {
			w.metrics.retry.Inc()
		}
	}
	w.refreshGauge()
	return len(retryableIDs) == 0
}

func (w *batchWorker) drainOnce(ctx context.Context) error {
	for w.outbox.Stats().Depth > 0 {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !w.sendPending(ctx) {
			return errors.New("report flush incomplete; items retained in outbox")
		}
	}
	return nil
}

func (w *batchWorker) flush(ctx context.Context) error {
	ch := make(chan error, 1)
	select {
	case w.flushCh <- ch:
	case <-w.doneCh:
		return w.drainOnce(ctx)
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-ch:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *batchWorker) close(ctx context.Context) error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	w.mu.Unlock()

	close(w.stopCh)
	<-w.doneCh

	err := w.drainOnce(ctx)
	_ = w.outbox.Close()
	return err
}

func (w *batchWorker) status() ChannelStatus {
	st := w.outbox.Stats()
	return ChannelStatus{
		Channel:           w.cfg.Channel,
		Enabled:           true,
		QueueDepth:        st.Depth,
		OutboxBytes:       st.Bytes,
		OldestAgeMs:       st.OldestAge.Milliseconds(),
		DroppedTotal:      w.droppedTotal.Load(),
		RetryTotal:        w.retryTotal.Load(),
		PermanentRejected: w.permanentRejected.Load(),
	}
}

func (w *batchWorker) refreshGauge() {
	if w.metrics == nil {
		return
	}
	st := w.outbox.Stats()
	w.metrics.queueDepth.Set(int64(st.Depth))
	w.metrics.oldestAgeMs.Set(st.OldestAge.Milliseconds())
}

func jitterDuration(d time.Duration) time.Duration {
	spread := d / 5
	if spread <= 0 {
		return d
	}
	return d - spread/2 + time.Duration(rand.Int64N(int64(spread)))
}
