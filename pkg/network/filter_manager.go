package network

import (
	"context"
	"sync"
	"sync/atomic"

	"go-voy/pkg/buffer"
)

// FilterManager owns the filter chain for one connection and drives the read
// loop. It implements FilterCallbacks, so filters can write and close without
// knowing about the socket.
type FilterManager struct {
	conn         Connection
	filters      []Filter
	writeFilters []WriteFilter

	ctx    context.Context
	cancel context.CancelFunc

	writeMu   sync.Mutex
	closeOnce sync.Once
	closed    atomic.Bool
}

// NewFilterManager creates the per-connection filter instances.
func NewFilterManager(conn Connection, factories []FilterFactory) *FilterManager {
	ctx, cancel := context.WithCancel(context.Background())
	fm := &FilterManager{
		conn:   conn,
		ctx:    ctx,
		cancel: cancel,
	}
	for _, factory := range factories {
		if factory == nil {
			continue
		}
		f := factory(fm)
		if f == nil {
			continue
		}
		fm.filters = append(fm.filters, f)
		fm.writeFilters = append(fm.writeFilters, f)
	}
	return fm
}

// Connection implements FilterCallbacks.
func (fm *FilterManager) Connection() Connection { return fm.conn }

// Context implements FilterCallbacks. It is canceled when the connection closes.
func (fm *FilterManager) Context() context.Context { return fm.ctx }

// Write implements FilterCallbacks. Bytes are passed through the write filter
// chain before hitting the socket.
func (fm *FilterManager) Write(data []byte) error {
	if fm.closed.Load() {
		return ErrConnectionClosed
	}
	fm.writeMu.Lock()
	defer fm.writeMu.Unlock()

	b := buffer.FromBytes(append([]byte(nil), data...))
	for _, f := range fm.writeFilters {
		if f.OnWrite(b, false) == StopIteration {
			// The filter took ownership of the bytes.
			return nil
		}
	}
	_, err := fm.conn.Write(b.Bytes())
	return err
}

// Close implements FilterCallbacks.
func (fm *FilterManager) Close() error {
	var err error
	fm.closeOnce.Do(func() {
		fm.closed.Store(true)
		fm.cancel()
		for i := len(fm.filters) - 1; i >= 0; i-- {
			fm.filters[i].OnDestroy()
		}
		err = fm.conn.Close()
	})
	return err
}

// Run blocks until the connection is closed, dispatching reads to the filter
// chain. It always closes the connection on return.
func (fm *FilterManager) Run() {
	defer fm.Close()

	for _, f := range fm.filters {
		if f.OnNewConnection() == StopIteration {
			return
		}
	}

	readBuf := make([]byte, 32*1024)
	for {
		n, err := fm.conn.Read(readBuf)
		if n > 0 {
			data := buffer.FromBytes(append([]byte(nil), readBuf[:n]...))
			fm.onData(data, false)
		}
		if err != nil {
			fm.onData(buffer.New(), true)
			return
		}
	}
}

func (fm *FilterManager) onData(data *buffer.Buffer, endStream bool) {
	for _, f := range fm.filters {
		if f.OnData(data, endStream) == StopIteration {
			return
		}
	}
}
