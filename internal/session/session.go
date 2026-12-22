package session

import "errors"

type SessionID uint64
type BackendID uint64

var (
	ErrSessionNotFound        = errors.New("session not found")
	ErrBackendAlreadyAssigned = errors.New("backend already assigned")
	ErrBackendNotAssigned     = errors.New("backend not assigned")
	ErrInvalidBackendID       = errors.New("invalid backend ID")
)

type Session struct {
	ID         SessionID
	Parameters map[string]string

	BackendID  BackendID
	HasBackend bool
}
