package pool

import (
	"errors"
	"net"
	"sync"
)

var (
	ErrNilConnection      = errors.New("pool: nil backend connection")
	ErrBackendNotFound    = errors.New("pool: backend not found")
	ErrNoAvailableBackend = errors.New("pool: no available backend")
	ErrBackendNotInUse    = errors.New("pool: backend is not in use")
	ErrBackendNotReusable = errors.New("pool: backend is not eligible for release")
	ErrBackendInUse       = errors.New("pool: cannot remove backend in use")
	ErrInvalidPoolPolicy  = errors.New("pool: invalid policy")
	ErrManagerClosed      = errors.New("pool: manager is closed")
)

type Manager struct {
	mu       sync.Mutex
	backends map[BackendID]*Backend
	nextID   BackendID
	policy   Policy
	closed   bool
}

func NewManager(policy Policy) (*Manager, error) {
	if policy == nil {
		return nil, ErrInvalidPoolPolicy
	}

	return &Manager{
		backends: make(map[BackendID]*Backend),
		policy:   policy,
	}, nil
}

// Register adds an established backend connection to the pool.
// On success the manager takes ownership of conn.
func (m *Manager) Register(conn net.Conn) (BackendID, error) {
	if conn == nil {
		return 0, ErrNilConnection
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed {
		return 0, ErrManagerClosed
	}

	m.nextID++
	id := m.nextID

	backend := newBackend(id, conn)

	if err := transitionBackend(backend, BackendIdle); err != nil {
		return 0, err
	}

	m.backends[id] = backend
	return id, nil
}

// Acquire returns an idle backend and marks it as in use.
func (m *Manager) Acquire() (*Backend, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed {
		return nil, ErrManagerClosed
	}

	for _, backend := range m.backends {
		if backend.State() != BackendIdle {
			continue
		}

		if err := transitionBackend(backend, BackendInUse); err != nil {
			return nil, err
		}

		return backend, nil
	}

	return nil, ErrNoAvailableBackend
}

// Release returns an in use backend to the idle pool
// if the configured policy allows it.
// Backend reset must be performed before this
// in transaction pooling mode.
func (m *Manager) Release(
	id BackendID,
	ctx ReleaseContext,
) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed {
		return ErrManagerClosed
	}

	backend, ok := m.backends[id]
	if !ok {
		return ErrBackendNotFound
	}

	if backend.State() != BackendInUse {
		return ErrBackendNotInUse
	}

	if !m.policy.CanRelease(ctx) {
		return ErrBackendNotReusable
	}

	return transitionBackend(backend, BackendIdle)
}

// Remove removes and closes a backend.
// In use backends must not be removed.
func (m *Manager) Remove(id BackendID) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed {
		return ErrManagerClosed
	}

	backend, ok := m.backends[id]
	if !ok {
		return ErrBackendNotFound
	}

	switch backend.State() {
	case BackendInUse:
		return ErrBackendInUse

	case BackendIdle, BackendUnhealthy:
		// Allowed.

	default:
		return errors.New("pool: backend cannot be removed in its current state")
	}

	if err := transitionBackend(backend, BackendClosed); err != nil {
		return err
	}

	delete(m.backends, id)
	return backend.Conn().Close()
}

func (m *Manager) Count() int {
	m.mu.Lock()
	defer m.mu.Unlock()

	return len(m.backends)
}

// Close shuts down the manager and closes all registered backends.
func (m *Manager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed {
		return nil
	}

	m.closed = true

	var firstErr error

	for id, backend := range m.backends {
		if backend.State() != BackendClosed {
			if err := transitionBackend(backend, BackendClosed); err != nil {
				if firstErr == nil {
					firstErr = err
				}
			}
		}

		if err := backend.Conn().Close(); err != nil && firstErr == nil {
			firstErr = err
		}

		delete(m.backends, id)
	}

	return firstErr
}
 