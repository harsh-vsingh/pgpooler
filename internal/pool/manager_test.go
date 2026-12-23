package pool

import (
	"errors"
	"net"
	"testing"
)

func newTestManager(t *testing.T, policy Policy) *Manager {
	t.Helper()

	manager, err := NewManager(policy)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		_ = manager.Close()
	})

	return manager
}

func TestRegisterBackend(t *testing.T) {
	manager := newTestManager(t, TransactionPolicy{})

	left, right := net.Pipe()
	defer right.Close()

	id, err := manager.Register(left)
	if err != nil {
		t.Fatal(err)
	}

	if id == 0 {
		t.Fatal("expected non-zero backend ID")
	}

	if manager.Count() != 1 {
		t.Fatalf("backend count = %d, want 1", manager.Count())
	}
}

func TestRegisterNilConnection(t *testing.T) {
	manager := newTestManager(t, TransactionPolicy{})

	_, err := manager.Register(nil)
	if !errors.Is(err, ErrNilConnection) {
		t.Fatalf("got %v, want ErrNilConnection", err)
	}
}

func TestAcquireBackend(t *testing.T) {
	manager := newTestManager(t, TransactionPolicy{})

	left, right := net.Pipe()
	defer right.Close()

	id, err := manager.Register(left)
	if err != nil {
		t.Fatal(err)
	}

	backend, err := manager.Acquire()
	if err != nil {
		t.Fatal(err)
	}

	if backend.ID() != id {
		t.Fatalf("backend ID = %d, want %d", backend.ID(), id)
	}

	if backend.State() != BackendInUse {
		t.Fatalf("backend state = %v, want BackendInUse", backend.State())
	}
}

func TestAcquireNoAvailableBackend(t *testing.T) {
	manager := newTestManager(t, TransactionPolicy{})

	_, err := manager.Acquire()
	if !errors.Is(err, ErrNoAvailableBackend) {
		t.Fatalf("got %v, want ErrNoAvailableBackend", err)
	}
}

func TestReleaseTransactionBackend(t *testing.T) {
	manager := newTestManager(t, TransactionPolicy{})

	left, right := net.Pipe()
	defer right.Close()

	id, err := manager.Register(left)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := manager.Acquire(); err != nil {
		t.Fatal(err)
	}

	err = manager.Release(id, ReleaseContext{
		ReadyForQuery:     true,
		TransactionStatus: 'I',
	})
	if err != nil {
		t.Fatal(err)
	}

	backend, err := manager.Acquire()
	if err != nil {
		t.Fatal(err)
	}

	if backend.ID() != id {
		t.Fatalf("reacquired backend ID = %d, want %d", backend.ID(), id)
	}
}

func TestReleaseRejectsActiveTransaction(t *testing.T) {
	manager := newTestManager(t, TransactionPolicy{})

	left, right := net.Pipe()
	defer right.Close()

	id, err := manager.Register(left)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := manager.Acquire(); err != nil {
		t.Fatal(err)
	}

	err = manager.Release(id, ReleaseContext{
		ReadyForQuery:     true,
		TransactionStatus: 'T',
	})

	if !errors.Is(err, ErrBackendNotReusable) {
		t.Fatalf("got %v, want ErrBackendNotReusable", err)
	}
}

func TestReleaseSessionBackend(t *testing.T) {
	manager := newTestManager(t, SessionPolicy{})

	left, right := net.Pipe()
	defer right.Close()

	id, err := manager.Register(left)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := manager.Acquire(); err != nil {
		t.Fatal(err)
	}

	err = manager.Release(id, ReleaseContext{
		SessionClosed: true,
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestRemoveBackend(t *testing.T) {
	manager := newTestManager(t, TransactionPolicy{})

	left, right := net.Pipe()
	defer right.Close()

	id, err := manager.Register(left)
	if err != nil {
		t.Fatal(err)
	}

	if err := manager.Remove(id); err != nil {
		t.Fatal(err)
	}

	if manager.Count() != 0 {
		t.Fatalf("backend count = %d, want 0", manager.Count())
	}

	if err := manager.Remove(id); !errors.Is(err, ErrBackendNotFound) {
		t.Fatalf("got %v, want ErrBackendNotFound", err)
	}
}

func TestNewManagerRejectsNilPolicy(t *testing.T) {
	_, err := NewManager(nil)
	if !errors.Is(err, ErrInvalidPoolPolicy) {
		t.Fatalf("got %v, want ErrInvalidPoolPolicy", err)
	}
}

func TestRemoveRejectsInUseBackend(t *testing.T) {
	manager := newTestManager(t, TransactionPolicy{})

	left, right := net.Pipe()
	defer right.Close()

	id, err := manager.Register(left)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := manager.Acquire(); err != nil {
		t.Fatal(err)
	}

	if err := manager.Remove(id); !errors.Is(err, ErrBackendInUse) {
		t.Fatalf("got %v, want ErrBackendInUse", err)
	}

	if manager.Count() != 1 {
		t.Fatalf("backend count = %d, want 1", manager.Count())
	}
}

func TestManagerRejectsOperationsAfterClose(t *testing.T) {
	manager := newTestManager(t, TransactionPolicy{})

	if err := manager.Close(); err != nil {
		t.Fatal(err)
	}

	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()

	if _, err := manager.Register(left); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("Register got %v, want ErrManagerClosed", err)
	}

	if _, err := manager.Acquire(); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("Acquire got %v, want ErrManagerClosed", err)
	}
}

func TestRejectedReleaseKeepsBackendInUse(t *testing.T) {
	manager := newTestManager(t, TransactionPolicy{})

	left, right := net.Pipe()
	defer right.Close()

	id, err := manager.Register(left)
	if err != nil {
		t.Fatal(err)
	}

	backend, err := manager.Acquire()
	if err != nil {
		t.Fatal(err)
	}

	err = manager.Release(id, ReleaseContext{
		ReadyForQuery:     true,
		TransactionStatus: 'T',
	})

	if !errors.Is(err, ErrBackendNotReusable) {
		t.Fatalf("got %v, want ErrBackendNotReusable", err)
	}

	if backend.State() != BackendInUse {
		t.Fatalf("state = %v, want BackendInUse", backend.State())
	}
}

func TestManagerCloseIsIdempotent(t *testing.T) {
	manager := newTestManager(t, TransactionPolicy{})

	left, right := net.Pipe()
	defer right.Close()

	if _, err := manager.Register(left); err != nil {
		t.Fatal(err)
	}

	if err := manager.Close(); err != nil {
		t.Fatal(err)
	}

	if err := manager.Close(); err != nil {
		t.Fatal(err)
	}

	if manager.Count() != 0 {
		t.Fatalf("backend count = %d, want 0", manager.Count())
	}
}
