package network

import (
	"context"

	"go-voy/pkg/buffer"
)

// FilterStatus is returned by network filters. Continue invokes the next
// filter; StopIteration stops iteration for the current event but leaves the
// connection open.
type FilterStatus int

const (
	// Continue passes control to the next filter.
	Continue FilterStatus = iota
	// StopIteration stops iteration for this event.
	StopIteration
)

// FilterCallbacks lets a filter interact with the owning connection.
type FilterCallbacks interface {
	Connection() Connection
	// Context returns a context canceled when the downstream connection closes.
	Context() context.Context
	// Write sends bytes through the write filter chain and then the socket.
	Write(data []byte) error
	Close() error
}

// ReadFilter receives connection events.
type ReadFilter interface {
	OnNewConnection() FilterStatus
	OnData(data *buffer.Buffer, endStream bool) FilterStatus
}

// WriteFilter observes or mutates outbound bytes.
type WriteFilter interface {
	OnWrite(data *buffer.Buffer, endStream bool) FilterStatus
}

// Filter is a network filter with both read and write sides.
type Filter interface {
	ReadFilter
	WriteFilter
	OnDestroy()
}

// FilterFactory creates one filter instance for a connection.
type FilterFactory func(callbacks FilterCallbacks) Filter

// PassThroughFilter provides no-op implementations so concrete filters only
// override what they need.
type PassThroughFilter struct{}

// OnNewConnection implements ReadFilter.
func (PassThroughFilter) OnNewConnection() FilterStatus { return Continue }

// OnData implements ReadFilter.
func (PassThroughFilter) OnData(*buffer.Buffer, bool) FilterStatus { return Continue }

// OnWrite implements WriteFilter.
func (PassThroughFilter) OnWrite(*buffer.Buffer, bool) FilterStatus { return Continue }

// OnDestroy implements Filter.
func (PassThroughFilter) OnDestroy() {}
