// Package network contains the connection abstraction and the network filter
// pipeline. It is the Go equivalent of envoy/network plus the filter manager
// in source/common/network.
package network

import (
	"errors"
	"net"
	"sync/atomic"
)

// ErrConnectionClosed is returned when a write happens after close.
var ErrConnectionClosed = errors.New("connection closed")

// Connection is the subset of net.Conn needed by filters.
type Connection interface {
	Read(p []byte) (int, error)
	Write(p []byte) (int, error)
	Close() error
	LocalAddr() net.Addr
	RemoteAddr() net.Addr
	ID() uint64
}

type tcpConnection struct {
	net.Conn
	id uint64
}

// NewConnection wraps a net.Conn with a stable ID used in logs and stats.
func NewConnection(conn net.Conn, id uint64) Connection {
	return &tcpConnection{Conn: conn, id: id}
}

func (c *tcpConnection) ID() uint64 { return c.id }

// ConnIDGenerator hands out process local connection IDs.
type ConnIDGenerator struct {
	next atomic.Uint64
}

// Next returns the next ID.
func (g *ConnIDGenerator) Next() uint64 { return g.next.Add(1) }
