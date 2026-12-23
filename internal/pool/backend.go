package pool

import (
	"net"
	"sync/atomic"
)

type BackendID uint64

type BackendState uint32

const (
	BackendNew BackendState = iota
	BackendIdle
	BackendInUse
	BackendUnhealthy
	BackendClosed
)

type Backend struct {
	id    BackendID
	conn  net.Conn
	state atomic.Uint32
}

func newBackend(id BackendID, conn net.Conn) *Backend {
	backend := &Backend{
		id:   id,
		conn: conn,
	}
	backend.state.Store(uint32(BackendNew))
	return backend
}

func (b *Backend) ID() BackendID {
	return b.id
}

func (b *Backend) Conn() net.Conn {
	return b.conn
}

func (b *Backend) State() BackendState {
	return BackendState(b.state.Load())
}
