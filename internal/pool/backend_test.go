package pool

import (
	"net"
	"testing"
)

func TestBackendLifecycle(t *testing.T) {
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()

	backend := newBackend(1, left)

	if got := backend.State(); got != BackendNew {
		t.Fatalf("initial state = %v, want BackendNew", got)
	}

	if err := transitionBackend(backend, BackendIdle); err != nil {
		t.Fatal(err)
	}

	if got := backend.State(); got != BackendIdle {
		t.Fatalf("state = %v, want BackendIdle", got)
	}

	if err := transitionBackend(backend, BackendInUse); err != nil {
		t.Fatal(err)
	}

	if got := backend.State(); got != BackendInUse {
		t.Fatalf("state = %v, want BackendInUse", got)
	}
}

func TestBackendRejectsInvalidTransition(t *testing.T) {
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()

	backend := newBackend(1, left)

	if err := transitionBackend(backend, BackendInUse); err == nil {
		t.Fatal("expected invalid transition error")
	}
}
