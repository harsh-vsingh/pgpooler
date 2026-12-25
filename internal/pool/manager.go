package pool

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

var (
	ErrManagerClosed   = errors.New("pool: manager is closed")
	ErrNoFactory       = errors.New("pool: factory is nil")
	ErrNilConnection   = errors.New("pool: factory returned a nil connection")
	ErrBackendNotInUse = errors.New("pool: backend is not in use")
)

type Stats struct {
	Open      int
	Opening   int
	Idle      int
	InUse     int
	Resetting int
	Waiting   int
}

type waiter struct {
	ready    chan struct{}
	signaled bool
}

type Manager struct {
	mu       sync.Mutex
	config   Config
	factory  Factory
	resetter Resetter
	backends map[uint64]*backend
	idle     []*backend
	waiters  []*waiter
	nextID   uint64
	opening  int
	closed   bool
	ctx      context.Context
	cancel   context.CancelFunc
}

func NewManager(cfg Config, factory Factory, resetter Resetter) (*Manager, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if factory == nil {
		return nil, ErrNoFactory
	}
	if resetter == nil {
		return nil, ErrResetterRequired
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Manager{
		config:   cfg,
		factory:  factory,
		resetter: resetter,
		backends: make(map[uint64]*backend),
		ctx:      ctx,
		cancel:   cancel,
	}, nil
}

// Acquire returns an exclusive lease. Waiters are served in FIFO order.
func (m *Manager) Acquire(ctx context.Context) (*Lease, error) {
	if ctx == nil {
		return nil, errors.New("pool: nil acquire context")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, ErrManagerClosed
	}

	// New arrivals cannot bypass already queued waiters.
	if len(m.waiters) == 0 {
		b, expired := m.takeIdleLocked(time.Now())
		if b != nil {
			if err := transitionBackend(b, backendInUse); err != nil {
				m.mu.Unlock()
				closeBackends(expired)
				return nil, err
			}
			m.mu.Unlock()
			closeBackends(expired)
			return &Lease{manager: m, backend: b}, nil
		}
		if m.openCountLocked() < m.config.MaxOpen {
			m.opening++
			m.mu.Unlock()
			closeBackends(expired)
			return m.openBackend(ctx)
		}
		closeBackends(expired)
	}

	w := &waiter{ready: make(chan struct{})}
	m.waiters = append(m.waiters, w)
	m.signalWaiterLocked()
	m.mu.Unlock()

	for {
		select {
		case <-ctx.Done():
			m.mu.Lock()
			m.removeWaiterLocked(w)
			m.signalWaiterLocked()
			m.mu.Unlock()
			return nil, ctx.Err()

		case <-w.ready:
			m.mu.Lock()
			if m.closed {
				m.removeWaiterLocked(w)
				m.mu.Unlock()
				return nil, ErrManagerClosed
			}
			if err := ctx.Err(); err != nil {
				m.removeWaiterLocked(w)
				m.signalWaiterLocked()
				m.mu.Unlock()
				return nil, err
			}
			if len(m.waiters) == 0 || m.waiters[0] != w {
				// Defensive: only the queue head should be signalled.
				w.signaled = false
				m.mu.Unlock()
				continue
			}

			b, expired := m.takeIdleLocked(time.Now())
			if b != nil {
				m.waiters = m.waiters[1:]
				if err := transitionBackend(b, backendInUse); err != nil {
					m.signalWaiterLocked()
					m.mu.Unlock()
					closeBackends(expired)
					return nil, err
				}
				m.signalWaiterLocked()
				m.mu.Unlock()
				closeBackends(expired)
				return &Lease{manager: m, backend: b}, nil
			}
			if m.openCountLocked() < m.config.MaxOpen {
				m.waiters = m.waiters[1:]
				m.opening++
				m.signalWaiterLocked()
				m.mu.Unlock()
				closeBackends(expired)
				return m.openBackend(ctx)
			}

			// A resource was consumed by an operation already in flight.
			// Keep this waiter at the head and wait for the next signal.
			w.signaled = false
			w.ready = make(chan struct{})
			m.mu.Unlock()
			closeBackends(expired)
		}
	}
}

func (m *Manager) openBackend(ctx context.Context) (*Lease, error) {
	openCtx, cancel := context.WithCancel(ctx)
	stopManagerCancel := context.AfterFunc(m.ctx, cancel)
	conn, openErr := m.factory.Open(openCtx)
	stopManagerCancel()
	cancel()

	m.mu.Lock()
	m.opening--
	if m.closed {
		m.signalWaiterLocked()
		m.mu.Unlock()
		if conn != nil {
			_ = conn.Close()
		}
		return nil, ErrManagerClosed
	}
	if err := ctx.Err(); err != nil {
		m.signalWaiterLocked()
		m.mu.Unlock()
		if conn != nil {
			_ = conn.Close()
		}
		return nil, err
	}
	if openErr != nil {
		m.signalWaiterLocked()
		m.mu.Unlock()
		if conn != nil {
			_ = conn.Close()
		}
		return nil, fmt.Errorf("pool: open backend: %w", openErr)
	}
	if conn == nil {
		m.signalWaiterLocked()
		m.mu.Unlock()
		return nil, ErrNilConnection
	}

	m.nextID++
	b := newBackend(m.nextID, conn, time.Now())
	if err := transitionBackend(b, backendInUse); err != nil {
		m.mu.Unlock()
		_ = conn.Close()
		return nil, err
	}
	m.backends[b.id] = b
	m.mu.Unlock()
	return &Lease{manager: m, backend: b}, nil
}

func (m *Manager) release(ctx context.Context, b *backend) error {
	m.mu.Lock()
	current, ok := m.backends[b.id]
	if !ok || current != b {
		m.mu.Unlock()
		return ErrManagerClosed
	}
	if m.closed {
		m.mu.Unlock()
		return ErrManagerClosed
	}
	if b.state != backendInUse {
		m.mu.Unlock()
		return ErrBackendNotInUse
	}
	if err := ctx.Err(); err != nil {
		m.mu.Unlock()
		_ = m.discard(b)
		return err
	}
	if err := transitionBackend(b, backendResetting); err != nil {
		m.mu.Unlock()
		return err
	}
	m.mu.Unlock()

	resetCtx := ctx
	cancel := func() {}
	if m.config.ResetTimeout > 0 {
		resetCtx, cancel = context.WithTimeout(ctx, m.config.ResetTimeout)
	}
	resetErr := m.resetter.Reset(resetCtx, b.conn)
	resetContextErr := resetCtx.Err()
	cancel()

	m.mu.Lock()
	current, ok = m.backends[b.id]
	if !ok || current != b || m.closed {
		m.mu.Unlock()
		return ErrManagerClosed
	}
	if resetErr != nil || ctx.Err() != nil || resetContextErr != nil {
		m.removeLockedForClose(b)
		m.mu.Unlock()
		closeErr := b.conn.Close()
		cause := ctx.Err()
		if cause == nil {
			cause = resetContextErr
		}
		if cause == nil {
			cause = resetErr
		}
		if closeErr != nil {
			if ctx.Err() != nil || resetContextErr != nil {
				return fmt.Errorf("%w (close backend: %v)", cause, closeErr)
			}
			return fmt.Errorf("%w: %v (close backend: %v)", ErrResetFailed, cause, closeErr)
		}
		if ctx.Err() != nil || resetContextErr != nil {
			return cause
		}
		return fmt.Errorf("%w: %v", ErrResetFailed, cause)
	}
	if b.lifetimeExpired(time.Now(), m.config) || len(m.idle) >= m.config.MaxIdle {
		m.removeLockedForClose(b)
		m.mu.Unlock()
		return b.conn.Close()
	}
	if err := transitionBackend(b, backendIdle); err != nil {
		m.removeLockedForClose(b)
		m.mu.Unlock()
		_ = b.conn.Close()
		return err
	}
	b.lastUsed = time.Now()
	m.idle = append(m.idle, b)
	m.signalWaiterLocked()
	m.mu.Unlock()
	return nil
}

func (m *Manager) discard(b *backend) error {
	if b == nil {
		return nil
	}
	m.mu.Lock()
	current, ok := m.backends[b.id]
	if !ok || current != b {
		m.mu.Unlock()
		return nil
	}
	m.removeLockedForClose(b)
	m.mu.Unlock()
	return b.conn.Close()
}

func (m *Manager) removeLockedForClose(b *backend) {
	m.removeLocked(b)
	if b.state == backendInUse || b.state == backendResetting {
		_ = transitionBackend(b, backendUnhealthy)
	}
	if b.state == backendIdle || b.state == backendNew || b.state == backendUnhealthy {
		_ = transitionBackend(b, backendClosed)
	}
	m.signalWaiterLocked()
}

func (m *Manager) takeIdleLocked(now time.Time) (*backend, []*backend) {
	var expired []*backend
	for len(m.idle) > 0 {
		b := m.idle[0]
		m.idle = m.idle[1:]
		if b.expired(now, m.config) {
			m.removeLocked(b)
			_ = transitionBackend(b, backendClosed)
			expired = append(expired, b)
			continue
		}
		return b, expired
	}
	return nil, expired
}

func (m *Manager) removeLocked(b *backend) {
	delete(m.backends, b.id)
	for i, candidate := range m.idle {
		if candidate == b {
			m.idle = append(m.idle[:i], m.idle[i+1:]...)
			break
		}
	}
}

func (m *Manager) openCountLocked() int { return len(m.backends) + m.opening }

func (m *Manager) signalWaiterLocked() {
	if m.closed {
		for _, w := range m.waiters {
			if !w.signaled {
				close(w.ready)
				w.signaled = true
			}
		}
		return
	}
	if len(m.waiters) == 0 || len(m.idle) == 0 && m.openCountLocked() >= m.config.MaxOpen {
		return
	}
	w := m.waiters[0]
	if !w.signaled {
		close(w.ready)
		w.signaled = true
	}
}

func (m *Manager) removeWaiterLocked(target *waiter) {
	for i, w := range m.waiters {
		if w == target {
			m.waiters = append(m.waiters[:i], m.waiters[i+1:]...)
			return
		}
	}
}

func (m *Manager) Stats() Stats {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := Stats{Open: len(m.backends), Opening: m.opening, Idle: len(m.idle), Waiting: len(m.waiters)}
	for _, b := range m.backends {
		switch b.state {
		case backendInUse:
			s.InUse++
		case backendResetting:
			s.Resetting++
		}
	}
	return s
}

// Close immediately closes all established connections and cancels in-flight
// factory calls. Factories must honor their context; late returned connections
// are closed by openBackend.
func (m *Manager) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	m.cancel()
	m.signalWaiterLocked()
	backends := make([]*backend, 0, len(m.backends))
	for _, b := range m.backends {
		if b.state == backendInUse || b.state == backendResetting {
			_ = transitionBackend(b, backendUnhealthy)
		}
		if b.state != backendClosed {
			_ = transitionBackend(b, backendClosed)
		}
		backends = append(backends, b)
	}
	m.backends = make(map[uint64]*backend)
	m.idle = nil
	m.mu.Unlock()

	var firstErr error
	for _, b := range backends {
		if err := b.conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func closeBackends(backends []*backend) {
	for _, b := range backends {
		_ = b.conn.Close()
	}
}
