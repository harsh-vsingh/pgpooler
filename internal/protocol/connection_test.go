package protocol

import (
	"bytes"
	"testing"
)

func TestProtocolConnectionStartupAuthenticationAndQuery(t *testing.T) {
	conn := NewProtocolConnection()

	// Client sends StartupMessage.
	events, err := conn.Feed(
		FrontendToBackend,
		testStartupFrame(ProtocolVersion30, map[string]string{
			"user":     "postgres",
			"database": "app",
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	if len(events) != 1 {
		t.Fatalf("startup events = %d, want 1", len(events))
	}
	if events[0].Kind != EventStartupReceived {
		t.Fatalf("event = %v, want EventStartupReceived", events[0].Kind)
	}
	if conn.State() != StateAuthenticating {
		t.Fatalf("state = %v, want StateAuthenticating", conn.State())
	}

	// Backend sends AuthenticationOk followed by ReadyForQuery
	// in the same TCP read.
	authPayload := []byte{0, 0, 0, 0}
	auth := testMessageFrame(BackendAuthentication, authPayload)
	ready := testMessageFrame(BackendReadyForQuery, []byte{'I'})
	backendData := append(auth, ready...)

	events, err = conn.Feed(BackendToFrontend, backendData)
	if err != nil {
		t.Fatal(err)
	}

	if len(events) != 2 {
		t.Fatalf("backend events = %d, want 2", len(events))
	}
	if events[0].Kind != EventAuthentication {
		t.Errorf("first event = %v, want EventAuthentication", events[0].Kind)
	}
	if events[1].Kind != EventReadyForQuery {
		t.Errorf("second event = %v, want EventReadyForQuery", events[1].Kind)
	}
	if conn.State() != StateReady {
		t.Fatalf("state = %v, want StateReady", conn.State())
	}

	// Client sends a query.
	events, err = conn.Feed(
		FrontendToBackend,
		testMessageFrame(FrontendQuery, []byte("SELECT 1\x00")),
	)
	if err != nil {
		t.Fatal(err)
	}

	if len(events) != 1 {
		t.Fatalf("query events = %d, want 1", len(events))
	}
	if events[0].Kind != EventMessage {
		t.Fatalf("event = %v, want EventMessage", events[0].Kind)
	}
	if conn.State() != StateProcessing {
		t.Fatalf("state = %v, want StateProcessing", conn.State())
	}
}

func TestProtocolConnectionSSLNegotiationBecomesOpaque(t *testing.T) {
	conn := NewProtocolConnection()

	// Client requests SSL.
	events, err := conn.Feed(
		FrontendToBackend,
		testSpecialStartupFrame(SSLRequestCode),
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 {
		t.Fatalf("startup events = %d, want 1", len(events))
	}
	if conn.State() != StateAwaitNegotiation {
		t.Fatalf("state = %v, want StateAwaitNegotiation", conn.State())
	}

	// Backend accepts SSL.
	events, err = conn.Feed(
		BackendToFrontend,
		[]byte{'S'},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 {
		t.Fatalf("negotiation events = %d, want 1", len(events))
	}
	if conn.State() != StateOpaque {
		t.Fatalf("state = %v, want StateOpaque", conn.State())
	}

	// Once SSL is accepted, both directions are treated as opaque bytes.
	clientTLS := []byte{0x16, 0x03, 0x01, 0x00, 0x05}
	events, err = conn.Feed(FrontendToBackend, clientTLS)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 {
		t.Fatalf("client opaque events = %d, want 1", len(events))
	}
	if events[0].Kind != EventOpaqueData {
		t.Fatalf("event = %v, want EventOpaqueData", events[0].Kind)
	}
	if !bytes.Equal(events[0].Raw, clientTLS) {
		t.Fatalf("opaque bytes = %v, want %v", events[0].Raw, clientTLS)
	}

	serverTLS := []byte{0x16, 0x03, 0x03, 0x00, 0x04}
	events, err = conn.Feed(BackendToFrontend, serverTLS)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 {
		t.Fatalf("backend opaque events = %d, want 1", len(events))
	}
	if events[0].Kind != EventOpaqueData {
		t.Fatalf("event = %v, want EventOpaqueData", events[0].Kind)
	}
	if !bytes.Equal(events[0].Raw, serverTLS) {
		t.Fatalf("opaque bytes = %v, want %v", events[0].Raw, serverTLS)
	}
}

func TestProtocolConnectionRejectsInvalidDirection(t *testing.T) {
	conn := NewProtocolConnection()

	_, err := conn.Feed(Direction(255), []byte{1})
	if err != ErrInvalidDirection {
		t.Fatalf("error = %v, want ErrInvalidDirection", err)
	}
}

func TestProtocolConnectionRejectsFeedAfterClosing(t *testing.T) {
	conn := NewProtocolConnection()

	_, err := conn.Feed(
		FrontendToBackend,
		testStartupFrame(ProtocolVersion30, map[string]string{
			"user": "postgres",
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	_, err = conn.Feed(
		FrontendToBackend,
		testMessageFrame(FrontendTerminate, nil),
	)
	if err != nil {
		t.Fatal(err)
	}

	if conn.State() != StateClosing {
		t.Fatalf("state = %v, want StateClosing", conn.State())
	}

	_, err = conn.Feed(FrontendToBackend, []byte{1})
	if err == nil {
		t.Fatal("expected error when feeding a closing connection")
	}
}
