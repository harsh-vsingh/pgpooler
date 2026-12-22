package session

import (
	"sync"
	"sync/atomic"
)

type Manager struct {
	mu       sync.RWMutex
	sessions map[SessionID]Session
	nextID   atomic.Uint64
}

func NewManager() *Manager {
	return &Manager{
		sessions: make(map[SessionID]Session),
	}
}

func (m *Manager) Create(parameters map[string]string) Session {
	id := SessionID(m.nextID.Add(1))

	session := Session{
		ID:         id,
		Parameters: cloneParameters(parameters),
	}

	m.mu.Lock()
	m.sessions[id] = session
	m.mu.Unlock()

	return cloneSession(session)
}

func (m *Manager) Get(id SessionID) (Session, bool) {
	m.mu.RLock()
	session, ok := m.sessions[id]
	m.mu.RUnlock()

	if !ok {
		return Session{}, false
	}

	return cloneSession(session), true
}

func (m *Manager) AssignBackend(
	id SessionID,
	backendID BackendID,
) error {
	if backendID == 0 {
		return ErrInvalidBackendID
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	session, ok := m.sessions[id]
	if !ok {
		return ErrSessionNotFound
	}

	if session.HasBackend {
		return ErrBackendAlreadyAssigned
	}

	session.BackendID = backendID
	session.HasBackend = true

	m.sessions[id] = session

	return nil
}

func (m *Manager) ReleaseBackend(id SessionID) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	session, ok := m.sessions[id]
	if !ok {
		return ErrSessionNotFound
	}

	if !session.HasBackend {
		return ErrBackendNotAssigned
	}

	session.BackendID = 0
	session.HasBackend = false

	m.sessions[id] = session

	return nil
}

func (m *Manager) Delete(id SessionID) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.sessions[id]; !ok {
		return false
	}

	delete(m.sessions, id)
	return true
}

func cloneSession(session Session) Session {
	session.Parameters = cloneParameters(session.Parameters)
	return session
}

func cloneParameters(params map[string]string) map[string]string {
	if params == nil {
		return nil
	}

	result := make(map[string]string, len(params))

	for key, value := range params {
		result[key] = value
	}

	return result
}
