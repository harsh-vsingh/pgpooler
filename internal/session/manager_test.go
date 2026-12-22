package session

import (
	"sync"
	"testing"
)

func TestCreateSession(t *testing.T) {
	manager := NewManager()

	parameters := map[string]string{
		"user":     "postgres",
		"database": "testdb",
	}

	session := manager.Create(parameters)

	if session.ID == 0 {
		t.Fatal("expected non-zero session ID")
	}

	if session.Parameters["user"] != "postgres" {
		t.Fatal("incorrect user parameter")
	}

	if session.HasBackend {
		t.Fatal("new session should not have a backend")
	}
}

func TestSessionIDsAreUnique(t *testing.T) {
	manager := NewManager()

	first := manager.Create(nil)
	second := manager.Create(nil)

	if first.ID == second.ID {
		t.Fatal("session IDs should be unique")
	}
}

func TestBackendAssignment(t *testing.T) {
	manager := NewManager()

	session := manager.Create(nil)

	if err := manager.AssignBackend(session.ID, 10); err != nil {
		t.Fatal(err)
	}

	updated, ok := manager.Get(session.ID)
	if !ok {
		t.Fatal("session not found")
	}

	if !updated.HasBackend || updated.BackendID != 10 {
		t.Fatalf("unexpected backend assignment: %+v", updated)
	}

	if err := manager.AssignBackend(session.ID, 11); err != ErrBackendAlreadyAssigned {
		t.Fatalf("expected ErrBackendAlreadyAssigned, got %v", err)
	}
}

func TestBackendRelease(t *testing.T) {
	manager := NewManager()

	session := manager.Create(nil)

	if err := manager.AssignBackend(session.ID, 10); err != nil {
		t.Fatal(err)
	}

	if err := manager.ReleaseBackend(session.ID); err != nil {
		t.Fatal(err)
	}

	updated, _ := manager.Get(session.ID)

	if updated.HasBackend {
		t.Fatal("backend should have been released")
	}
}

func TestDeleteSession(t *testing.T) {
	manager := NewManager()

	session := manager.Create(nil)

	if !manager.Delete(session.ID) {
		t.Fatal("expected session to be deleted")
	}

	if _, ok := manager.Get(session.ID); ok {
		t.Fatal("session should not exist")
	}

	if manager.Delete(session.ID) {
		t.Fatal("deleting nonexistent session should return false")
	}
}

func TestSessionParametersAreCopied(t *testing.T) {
	manager := NewManager()

	params := map[string]string{"user": "postgres"}
	session := manager.Create(params)

	params["user"] = "modified"

	if session.Parameters["user"] != "postgres" {
		t.Fatal("session parameters should be independent of input map")
	}

	session.Parameters["user"] = "also-modified"

	stored, _ := manager.Get(session.ID)

	if stored.Parameters["user"] != "postgres" {
		t.Fatal("Get should return an independent parameter map")
	}
}

func TestAssignBackendInvalidID(t *testing.T) {
	manager := NewManager()
	session := manager.Create(nil)

	err := manager.AssignBackend(session.ID, 0)
	if err != ErrInvalidBackendID {
		t.Fatalf("got %v, want ErrInvalidBackendID", err)
	}
}

func TestAssignBackendSessionNotFound(t *testing.T) {
	manager := NewManager()

	err := manager.AssignBackend(SessionID(999), BackendID(10))
	if err != ErrSessionNotFound {
		t.Fatalf("got %v, want ErrSessionNotFound", err)
	}
}

func TestReleaseBackendNotAssigned(t *testing.T) {
	manager := NewManager()
	session := manager.Create(nil)

	err := manager.ReleaseBackend(session.ID)
	if err != ErrBackendNotAssigned {
		t.Fatalf("got %v, want ErrBackendNotAssigned", err)
	}
}

func TestConcurrentSessionCreation(t *testing.T) {
	manager := NewManager()

	const count = 100

	ids := make(chan SessionID, count)

	var wg sync.WaitGroup

	for i := 0; i < count; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			session := manager.Create(map[string]string{
				"user": "postgres",
			})

			ids <- session.ID
		}()
	}

	wg.Wait()
	close(ids)

	seen := make(map[SessionID]bool)

	for id := range ids {
		if id == 0 {
			t.Fatal("session ID must not be zero")
		}

		if seen[id] {
			t.Fatalf("duplicate session ID: %d", id)
		}

		seen[id] = true
	}

	if len(seen) != count {
		t.Fatalf("created %d unique sessions, want %d", len(seen), count)
	}
}

func TestConcurrentGetAndDelete(t *testing.T) {
	manager := NewManager()
	session := manager.Create(nil)

	var wg sync.WaitGroup

	wg.Add(2)

	go func() {
		defer wg.Done()

		for i := 0; i < 100; i++ {
			manager.Get(session.ID)
		}
	}()

	go func() {
		defer wg.Done()

		manager.Delete(session.ID)
	}()

	wg.Wait()
}
