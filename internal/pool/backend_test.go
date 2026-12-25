package pool

import (
	"net"
	"testing"
	"time"
)

func TestBackendLifecycle(t *testing.T) {
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()

	now := time.Now()
	backend := newBackend(1, left, now)

	if backend.id != 1 {
		t.Fatalf("backend ID = %d, want 1", backend.id)
	}

	if backend.conn != left {
		t.Fatal("backend connection does not match")
	}

	if backend.state != backendNew {
		t.Fatalf("initial state = %v, want %v",
			backend.state, backendNew)
	}

	if !backend.createdAt.Equal(now) {
		t.Fatalf("createdAt = %v, want %v",
			backend.createdAt, now)
	}

	if !backend.lastUsed.Equal(now) {
		t.Fatalf("lastUsed = %v, want %v",
			backend.lastUsed, now)
	}

	if err := transitionBackend(backend, backendInUse); err != nil {
		t.Fatal(err)
	}

	if backend.state != backendInUse {
		t.Fatalf("state = %v, want %v",
			backend.state, backendInUse)
	}

	if err := transitionBackend(backend, backendResetting); err != nil {
		t.Fatal(err)
	}

	if backend.state != backendResetting {
		t.Fatalf("state = %v, want %v",
			backend.state, backendResetting)
	}

	if err := transitionBackend(backend, backendIdle); err != nil {
		t.Fatal(err)
	}

	if backend.state != backendIdle {
		t.Fatalf("state = %v, want %v",
			backend.state, backendIdle)
	}
}

func TestBackendRejectsInvalidTransition(t *testing.T) {
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()

	backend := newBackend(1, left, time.Now())

	if err := transitionBackend(backend, backendIdle); err == nil {
		t.Fatal("expected invalid transition from BackendNew to BackendIdle")
	}

	if backend.state != backendNew {
		t.Fatalf("state changed after invalid transition: %v", backend.state)
	}
}

func TestBackendExpiry(t *testing.T) {
	now := time.Now()

	backend := newBackend(1, nil, now)

	cfg := Config{
		MaxOpen:     5,
		MaxIdle:     5,
		MaxLifetime: time.Minute,
		IdleTimeout: 30 * time.Second,
	}

	if backend.expired(now.Add(10*time.Second), cfg) {
		t.Fatal("backend expired too early")
	}

	if !backend.expired(now.Add(31*time.Second), cfg) {
		t.Fatal("backend should have expired due to idle timeout")
	}

	if !backend.expired(now.Add(61*time.Second), cfg) {
		t.Fatal("backend should have expired due to maximum lifetime")
	}
}
