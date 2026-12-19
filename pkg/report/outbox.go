package report

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const (
	walMagic         uint32 = 0x47564F42 // "GVOB"
	walFrameHeaderSz        = 12         // 4B magic + 4B len + 4B crc32
	walFileName             = "wal.log"
	checkpointName          = "checkpoint.dat"
	defaultMaxBytes  int64  = 64 * 1024 * 1024
	defaultMaxItems  int    = 10000
)

// OutboxConfig configures a bounded persistent FileOutbox.
type OutboxConfig struct {
	MaxBytes          int64
	MaxItems          int
	SyncOnWrite       bool
	GroupSyncInterval time.Duration
}

// OutboxRecord is one durable record stored in the outbox.
type OutboxRecord struct {
	Seq        uint64
	EventID    string
	EnqueuedAt time.Time
	Payload    []byte
}

// OutboxStats reports current outbox depth, byte usage, and oldest item age.
type OutboxStats struct {
	Depth     int
	Bytes     int64
	OldestAge time.Duration
}

// FileOutbox is a crash-safe, bounded, FIFO persistent queue backed by a
// CRC-framed WAL file and an atomic checkpoint file.
type FileOutbox struct {
	dir string
	cfg OutboxConfig

	mu          sync.Mutex
	walFile     *os.File
	walBytes    int64
	nextSeq     uint64
	records     []OutboxRecord
	acked       map[uint64]struct{}
	totalAcked  int
	payloadSize int64
	dirtySync   bool
	closed      bool
	syncStop    chan struct{}
	syncDone    chan struct{}
}

// OpenOutbox opens or creates a FileOutbox in dir and recovers unacknowledged
// records, truncating any partial trailing crash frame.
func OpenOutbox(dir string, cfg OutboxConfig) (*FileOutbox, error) {
	if dir == "" {
		return nil, errors.New("outbox: dir is required")
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = defaultMaxBytes
	}
	if cfg.MaxItems <= 0 {
		cfg.MaxItems = defaultMaxItems
	}
	if cfg.GroupSyncInterval <= 0 && cfg.SyncOnWrite {
		cfg.GroupSyncInterval = 20 * time.Millisecond
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("outbox mkdir %q: %w", dir, err)
	}

	ob := &FileOutbox{
		dir:   dir,
		cfg:   cfg,
		acked: make(map[uint64]struct{}),
	}
	if err := ob.load(); err != nil {
		return nil, err
	}
	if cfg.SyncOnWrite && cfg.GroupSyncInterval > 0 {
		ob.syncStop = make(chan struct{})
		ob.syncDone = make(chan struct{})
		go ob.groupSyncLoop(cfg.GroupSyncInterval)
	}
	return ob, nil
}

func (o *FileOutbox) groupSyncLoop(interval time.Duration) {
	defer close(o.syncDone)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-o.syncStop:
			return
		case <-ticker.C:
			o.mu.Lock()
			if !o.closed && o.dirtySync && o.walFile != nil {
				_ = o.walFile.Sync()
				o.dirtySync = false
			}
			o.mu.Unlock()
		}
	}
}

func (o *FileOutbox) load() error {
	ackedSet, err := readCheckpoint(filepath.Join(o.dir, checkpointName))
	if err != nil {
		return err
	}

	walPath := filepath.Join(o.dir, walFileName)
	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("outbox open wal: %w", err)
	}

	var validEnd int64
	var maxSeq uint64
	for {
		var hdr [walFrameHeaderSz]byte
		_, err := io.ReadFull(f, hdr[:])
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			_ = f.Close()
			return fmt.Errorf("outbox read header: %w", err)
		}
		magic := binary.BigEndian.Uint32(hdr[0:4])
		length := binary.BigEndian.Uint32(hdr[4:8])
		wantCRC := binary.BigEndian.Uint32(hdr[8:12])
		if magic != walMagic || length == 0 || length > 32*1024*1024 {
			break
		}
		frame := make([]byte, length)
		if _, err := io.ReadFull(f, frame); err != nil {
			break
		}
		if crc32.ChecksumIEEE(frame) != wantCRC {
			break
		}
		rec, err := decodeRecord(frame)
		if err != nil {
			break
		}
		validEnd += int64(walFrameHeaderSz) + int64(length)
		if rec.Seq > maxSeq {
			maxSeq = rec.Seq
		}
		if _, isAcked := ackedSet[rec.Seq]; isAcked {
			o.acked[rec.Seq] = struct{}{}
			o.totalAcked++
		} else {
			o.records = append(o.records, rec)
			o.payloadSize += int64(len(rec.Payload))
		}
	}

	// Truncate any partial trailing frame from an unclean crash.
	if st, err := f.Stat(); err == nil && st.Size() != validEnd {
		if err := f.Truncate(validEnd); err != nil {
			_ = f.Close()
			return fmt.Errorf("outbox truncate trailing frame: %w", err)
		}
	}
	if _, err := f.Seek(validEnd, io.SeekStart); err != nil {
		_ = f.Close()
		return fmt.Errorf("outbox seek: %w", err)
	}

	o.walFile = f
	o.walBytes = validEnd
	o.nextSeq = maxSeq
	return nil
}

// Enqueue appends an immutable record to the outbox. If the outbox exceeds
// MaxItems or MaxBytes, oldest unacknowledged records are evicted and dropped=true
// is returned.
func (o *FileOutbox) Enqueue(eventID string, payload []byte) (dropped bool, err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return false, errors.New("outbox is closed")
	}

	cpPayload := append([]byte(nil), payload...)
	for len(o.records) >= o.cfg.MaxItems || (len(o.records) > 0 && o.payloadSize+int64(len(cpPayload)) > o.cfg.MaxBytes) {
		evicted := o.records[0]
		o.records = o.records[1:]
		o.payloadSize -= int64(len(evicted.Payload))
		o.acked[evicted.Seq] = struct{}{}
		o.totalAcked++
		dropped = true
	}

	o.nextSeq++
	rec := OutboxRecord{
		Seq:        o.nextSeq,
		EventID:    eventID,
		EnqueuedAt: time.Now().UTC(),
		Payload:    cpPayload,
	}
	if err := o.appendWAL(rec); err != nil {
		return dropped, err
	}
	o.records = append(o.records, rec)
	o.payloadSize += int64(len(cpPayload))
	if dropped && (o.totalAcked >= 256 || (o.cfg.MaxBytes > 0 && o.walBytes > 2*o.cfg.MaxBytes)) {
		_ = o.compactLocked()
	}
	return dropped, nil
}

func (o *FileOutbox) appendWAL(rec OutboxRecord) error {
	body := encodeRecord(rec)
	var hdr [walFrameHeaderSz]byte
	binary.BigEndian.PutUint32(hdr[0:4], walMagic)
	binary.BigEndian.PutUint32(hdr[4:8], uint32(len(body)))
	binary.BigEndian.PutUint32(hdr[8:12], crc32.ChecksumIEEE(body))

	if _, err := o.walFile.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := o.walFile.Write(body); err != nil {
		return err
	}
	if o.cfg.SyncOnWrite {
		if o.syncStop != nil {
			o.dirtySync = true
		} else {
			_ = o.walFile.Sync()
		}
	}
	o.walBytes += int64(walFrameHeaderSz + len(body))
	return nil
}

// PeekBatch returns up to maxItems (and maxBytes) pending records in FIFO order
// without removing them from the outbox.
func (o *FileOutbox) PeekBatch(maxItems int, maxBytes int) []OutboxRecord {
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.records) == 0 {
		return nil
	}
	if maxItems <= 0 {
		maxItems = len(o.records)
	}
	out := make([]OutboxRecord, 0, min(maxItems, len(o.records)))
	bytesAcc := 0
	for _, r := range o.records {
		if len(out) >= maxItems {
			break
		}
		if maxBytes > 0 && len(out) > 0 && bytesAcc+len(r.Payload) > maxBytes {
			break
		}
		out = append(out, OutboxRecord{
			Seq:        r.Seq,
			EventID:    r.EventID,
			EnqueuedAt: r.EnqueuedAt,
			Payload:    append([]byte(nil), r.Payload...),
		})
		bytesAcc += len(r.Payload)
	}
	return out
}

// Commit marks records whose EventID is in committedIDs as acknowledged/dropped
// and persists the checkpoint. When the WAL accumulates significant dead space,
// it compacts atomically.
func (o *FileOutbox) Commit(committedIDs map[string]struct{}) error {
	if len(committedIDs) == 0 {
		return nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return nil
	}

	remaining := make([]OutboxRecord, 0, len(o.records))
	var newPayloadSize int64
	changed := false
	for _, r := range o.records {
		if _, ok := committedIDs[r.EventID]; ok {
			o.acked[r.Seq] = struct{}{}
			o.totalAcked++
			changed = true
			continue
		}
		remaining = append(remaining, r)
		newPayloadSize += int64(len(r.Payload))
	}
	if !changed {
		return nil
	}
	o.records = remaining
	o.payloadSize = newPayloadSize

	if err := writeCheckpoint(filepath.Join(o.dir, checkpointName), o.acked); err != nil {
		return err
	}

	if o.totalAcked >= 256 || (len(o.records) == 0 && o.walBytes > 0) {
		if err := o.compactLocked(); err != nil {
			return err
		}
	}
	return nil
}

func (o *FileOutbox) compactLocked() error {
	tmpPath := filepath.Join(o.dir, walFileName+".tmp")
	tmpFile, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	var newBytes int64
	for _, r := range o.records {
		body := encodeRecord(r)
		var hdr [walFrameHeaderSz]byte
		binary.BigEndian.PutUint32(hdr[0:4], walMagic)
		binary.BigEndian.PutUint32(hdr[4:8], uint32(len(body)))
		binary.BigEndian.PutUint32(hdr[8:12], crc32.ChecksumIEEE(body))
		if _, err := tmpFile.Write(hdr[:]); err != nil {
			_ = tmpFile.Close()
			return err
		}
		if _, err := tmpFile.Write(body); err != nil {
			_ = tmpFile.Close()
			return err
		}
		newBytes += int64(walFrameHeaderSz + len(body))
	}
	_ = tmpFile.Sync()
	_ = tmpFile.Close()

	_ = o.walFile.Close()
	o.walFile = nil
	walPath := filepath.Join(o.dir, walFileName)
	if err := os.Rename(tmpPath, walPath); err != nil {
		// Reopen original WAL file so subsequent Enqueue calls do not fail on closed fd.
		if rf, rErr := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o644); rErr == nil {
			_, _ = rf.Seek(0, io.SeekEnd)
			o.walFile = rf
		}
		return err
	}
	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Seek(newBytes, io.SeekStart); err != nil {
		_ = f.Close()
		return err
	}
	o.walFile = f
	o.walBytes = newBytes
	o.acked = make(map[uint64]struct{})
	o.totalAcked = 0
	return writeCheckpoint(filepath.Join(o.dir, checkpointName), o.acked)
}

// Stats returns current queue depth, payload bytes, and oldest item age.
func (o *FileOutbox) Stats() OutboxStats {
	o.mu.Lock()
	defer o.mu.Unlock()
	var oldest time.Duration
	if len(o.records) > 0 {
		oldest = time.Since(o.records[0].EnqueuedAt)
		if oldest < 0 {
			oldest = 0
		}
	}
	return OutboxStats{
		Depth:     len(o.records),
		Bytes:     o.payloadSize,
		OldestAge: oldest,
	}
}

// Close flushes and closes the WAL file.
func (o *FileOutbox) Close() error {
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return nil
	}
	o.closed = true
	syncStop := o.syncStop
	syncDone := o.syncDone
	o.mu.Unlock()

	if syncStop != nil {
		close(syncStop)
		<-syncDone
	}

	o.mu.Lock()
	defer o.mu.Unlock()
	if o.walFile != nil {
		_ = o.walFile.Sync()
		o.dirtySync = false
		return o.walFile.Close()
	}
	return nil
}

func encodeRecord(rec OutboxRecord) []byte {
	idBytes := []byte(rec.EventID)
	out := make([]byte, 8+8+2+len(idBytes)+len(rec.Payload))
	binary.BigEndian.PutUint64(out[0:8], rec.Seq)
	binary.BigEndian.PutUint64(out[8:16], uint64(rec.EnqueuedAt.UnixNano()))
	binary.BigEndian.PutUint16(out[16:18], uint16(len(idBytes)))
	copy(out[18:18+len(idBytes)], idBytes)
	copy(out[18+len(idBytes):], rec.Payload)
	return out
}

func decodeRecord(b []byte) (OutboxRecord, error) {
	if len(b) < 18 {
		return OutboxRecord{}, errors.New("corrupt outbox record")
	}
	seq := binary.BigEndian.Uint64(b[0:8])
	ts := int64(binary.BigEndian.Uint64(b[8:16]))
	idLen := int(binary.BigEndian.Uint16(b[16:18]))
	if len(b) < 18+idLen {
		return OutboxRecord{}, errors.New("corrupt outbox record id")
	}
	return OutboxRecord{
		Seq:        seq,
		EnqueuedAt: time.Unix(0, ts).UTC(),
		EventID:    string(b[18 : 18+idLen]),
		Payload:    append([]byte(nil), b[18+idLen:]...),
	}, nil
}

func readCheckpoint(path string) (map[uint64]struct{}, error) {
	out := make(map[uint64]struct{})
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return out, nil
	}
	if err != nil {
		return nil, fmt.Errorf("outbox read checkpoint: %w", err)
	}
	for i := 0; i+8 <= len(data); i += 8 {
		seq := binary.BigEndian.Uint64(data[i : i+8])
		out[seq] = struct{}{}
	}
	return out, nil
}

func writeCheckpoint(path string, acked map[uint64]struct{}) error {
	buf := make([]byte, 0, len(acked)*8)
	var b [8]byte
	for seq := range acked {
		binary.BigEndian.PutUint64(b[:], seq)
		buf = append(buf, b[:]...)
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(buf); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
