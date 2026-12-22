package transaction

import (
	"testing"

	"github.com/harsh-vsingh/pgpooler/internal/protocol"
)

func TestTransactionStatus(t *testing.T) {
	manager := NewManager()

	tests := []struct {
		name     string
		txStatus byte
		expected Status
	}{
		{"idle", 'I', Idle},
		{"active", 'T', InTransaction},
		{"failed", 'E', Failed},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := protocol.ProtocolSnapshot{
				HasTransactionStatus: true,
				TransactionStatus:    tc.txStatus,
			}

			got, err := manager.Status(snapshot)
			if err != nil {
				t.Fatal(err)
			}

			if got != tc.expected {
				t.Fatalf("got %v, want %v", got, tc.expected)
			}
		})
	}
}

func TestTransactionStatusUnavailable(t *testing.T) {
	manager := NewManager()

	_, err := manager.Status(protocol.ProtocolSnapshot{})

	if err != ErrUnknownStatus {
		t.Fatalf("got %v, want ErrUnknownStatus", err)
	}
}

func TestCanReleaseBackend(t *testing.T) {
	manager := NewManager()

	tests := []struct {
		name     string
		snapshot protocol.ProtocolSnapshot
		expected bool
	}{
		{
			name: "idle",
			snapshot: protocol.ProtocolSnapshot{
				ReadyForQuery:        true,
				HasTransactionStatus: true,
				TransactionStatus:    'I',
			},
			expected: true,
		},
		{
			name: "active transaction",
			snapshot: protocol.ProtocolSnapshot{
				ReadyForQuery:        true,
				HasTransactionStatus: true,
				TransactionStatus:    'T',
			},
			expected: false,
		},
		{
			name: "failed transaction",
			snapshot: protocol.ProtocolSnapshot{
				ReadyForQuery:        true,
				HasTransactionStatus: true,
				TransactionStatus:    'E',
			},
			expected: false,
		},
		{
			name: "query processing",
			snapshot: protocol.ProtocolSnapshot{
				ReadyForQuery:        false,
				HasTransactionStatus: true,
				TransactionStatus:    'I',
			},
			expected: false,
		},
		{
			name: "closing",
			snapshot: protocol.ProtocolSnapshot{
				ReadyForQuery:        true,
				HasTransactionStatus: true,
				TransactionStatus:    'I',
				Closing:              true,
			},
			expected: false,
		},
		{
			name: "opaque",
			snapshot: protocol.ProtocolSnapshot{
				ReadyForQuery:        true,
				HasTransactionStatus: true,
				TransactionStatus:    'I',
				Opaque:               true,
			},
			expected: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := manager.CanReleaseBackend(tc.snapshot)

			if got != tc.expected {
				t.Fatalf("got %v, want %v", got, tc.expected)
			}
		})
	}
}

func TestTransactionStatusInvalidValue(t *testing.T) {
	manager := NewManager()

	snapshot := protocol.ProtocolSnapshot{
		HasTransactionStatus: true,
		TransactionStatus:    'X',
	}

	got, err := manager.Status(snapshot)

	if err != ErrUnknownStatus {
		t.Fatalf("got error %v, want ErrUnknownStatus", err)
	}

	if got != Unknown {
		t.Fatalf("got status %v, want Unknown", got)
	}
}

func TestCanReleaseBackendMissingTransactionStatus(t *testing.T) {
	manager := NewManager()

	snapshot := protocol.ProtocolSnapshot{
		ReadyForQuery: true,
	}

	if manager.CanReleaseBackend(snapshot) {
		t.Fatal("backend should not be released without transaction status")
	}
}

func TestCanReleaseBackendUnknownStatus(t *testing.T) {
	manager := NewManager()

	snapshot := protocol.ProtocolSnapshot{
		ReadyForQuery:        true,
		HasTransactionStatus: true,
		TransactionStatus:    'X',
	}

	if manager.CanReleaseBackend(snapshot) {
		t.Fatal("backend should not be released with unknown transaction status")
	}
}
