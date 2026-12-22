package transaction

import (
	"errors"

	"github.com/harsh-vsingh/pgpooler/internal/protocol"
)

type Status uint8

const (
	Unknown Status = iota
	Idle
	InTransaction
	Failed
)

var ErrUnknownStatus = errors.New("transaction status unavailable")

type Manager struct{}

func NewManager() *Manager {
	return &Manager{}
}

// Status extracts transaction status from the protocol snapshot.
func (m *Manager) Status(
	snapshot protocol.ProtocolSnapshot,
) (Status, error) {
	if !snapshot.HasTransactionStatus {
		return Unknown, ErrUnknownStatus
	}

	switch snapshot.TransactionStatus {
	case 'I':
		return Idle, nil

	case 'T':
		return InTransaction, nil

	case 'E':
		return Failed, nil

	default:
		return Unknown, ErrUnknownStatus
	}
}

// CanReleaseBackend determines whether the backend is eligible
// for release under transaction pooling policy.
func (m *Manager) CanReleaseBackend(
	snapshot protocol.ProtocolSnapshot,
) bool {
	if snapshot.Closing || snapshot.Opaque {
		return false
	}

	if !snapshot.ReadyForQuery || !snapshot.HasTransactionStatus {
		return false
	}

	return snapshot.TransactionStatus == 'I'
}
