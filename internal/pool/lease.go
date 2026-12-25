package pool

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
)

var ErrLeaseFinished = errors.New("pool: lease already finished")

// Lease is the exclusive right to use one backend. Stop all I/O before
// calling Release or Discard.
type Lease struct {
	manager  *Manager
	backend  *backend
	finished atomic.Bool
}

// ID returns the opaque backend identifier used for session association.
func (l *Lease) ID() uint64 {
	if l == nil || l.backend == nil {
		return 0
	}
	return l.backend.id
}

func (l *Lease) Conn() net.Conn {
	if l == nil || l.backend == nil || l.finished.Load() {
		return nil
	}
	return l.backend.conn
}

func (l *Lease) Release(ctx context.Context) error {
	if l == nil || l.manager == nil || l.backend == nil {
		return ErrLeaseFinished
	}
	if ctx == nil {
		return errors.New("pool: nil release context")
	}
	if !l.finished.CompareAndSwap(false, true) {
		return ErrLeaseFinished
	}
	return l.manager.release(ctx, l.backend)
}

func (l *Lease) Discard() error {
	if l == nil || l.manager == nil || l.backend == nil {
		return ErrLeaseFinished
	}
	if !l.finished.CompareAndSwap(false, true) {
		return ErrLeaseFinished
	}
	return l.manager.discard(l.backend)
}
