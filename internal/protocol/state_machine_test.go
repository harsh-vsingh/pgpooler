package protocol

import (
	"encoding/binary"
	"errors"
	"testing"
)

func smStartup(kind StartupPacketKind) *StreamPacket {
	startup := &StartupPacket{Kind: kind}

	if kind == StartupPacketMessage {
		startup.Message = &StartupMessage{
			Protocol: ProtocolVersion30,
		}
	} else {
		startup.Request = &StartupRequest{}
	}

	return &StreamPacket{
		Kind:    StreamStartupPacket,
		Startup: startup,
	}
}

func smMessage(direction Direction, typ byte, payload []byte) *StreamPacket {
	return &StreamPacket{
		Kind: StreamRegularMessage,
		Message: &Message{
			Type:      typ,
			Payload:   payload,
			Direction: direction,
		},
	}
}

func smReadyPayload(status byte) []byte {
	return []byte{status}
}

func smAuthOKPayload() []byte {
	payload := make([]byte, 4)
	binary.BigEndian.PutUint32(payload, AuthOK)
	return payload
}

func TestStateMachineInitialState(t *testing.T) {
	sm := newStateMachine()

	if got := sm.State(); got != StateAwaitStartup {
		t.Fatalf("initial state = %v, want %v", got, StateAwaitStartup)
	}
}

func TestStateMachineStartupAndNegotiation(t *testing.T) {
	tests := []struct {
		name      string
		response  byte
		wantState ProtocolState
	}{
		{
			name:      "rejected encryption",
			response:  'N',
			wantState: StateAwaitStartup,
		},
		{
			name:      "accepted SSL",
			response:  'S',
			wantState: StateOpaque,
		},
		{
			name:      "accepted GSS",
			response:  'G',
			wantState: StateOpaque,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sm := newStateMachine()

			event, err := sm.Process(
				FrontendToBackend,
				smStartup(StartupPacketSSLRequest),
			)
			if err != nil {
				t.Fatal(err)
			}
			if event.Kind != EventStartupReceived {
				t.Fatalf("event = %v, want EventStartupReceived", event.Kind)
			}
			if sm.State() != StateAwaitNegotiation {
				t.Fatalf("state = %v, want StateAwaitNegotiation", sm.State())
			}

			event, err = sm.Process(
				BackendToFrontend,
				&StreamPacket{
					Kind:                StreamNegotiationResponse,
					NegotiationResponse: tc.response,
				},
			)
			if err != nil {
				t.Fatal(err)
			}

			if event.Kind != EventNegotiationResponse {
				t.Fatalf("event = %v, want EventNegotiationResponse", event.Kind)
			}
			if sm.State() != tc.wantState {
				t.Fatalf("state = %v, want %v", sm.State(), tc.wantState)
			}
		})
	}
}

func TestStateMachineAuthenticationAndReady(t *testing.T) {
	sm := newStateMachine()

	_, err := sm.Process(
		FrontendToBackend,
		smStartup(StartupPacketMessage),
	)
	if err != nil {
		t.Fatal(err)
	}

	if sm.State() != StateAuthenticating {
		t.Fatalf("state = %v, want StateAuthenticating", sm.State())
	}

	event, err := sm.Process(
		BackendToFrontend,
		smMessage(
			BackendToFrontend,
			BackendAuthentication,
			smAuthOKPayload(),
		),
	)
	if err != nil {
		t.Fatal(err)
	}

	if event.Kind != EventAuthentication {
		t.Fatalf("event = %v, want EventAuthentication", event.Kind)
	}

	event, err = sm.Process(
		BackendToFrontend,
		smMessage(
			BackendToFrontend,
			BackendReadyForQuery,
			smReadyPayload('I'),
		),
	)
	if err != nil {
		t.Fatal(err)
	}

	if event.Kind != EventReadyForQuery {
		t.Fatalf("event = %v, want EventReadyForQuery", event.Kind)
	}
	if event.ReadyForQuery == nil || event.ReadyForQuery.TxStatus != 'I' {
		t.Fatalf("unexpected ReadyForQuery event: %#v", event)
	}
	if sm.State() != StateReady {
		t.Fatalf("state = %v, want StateReady", sm.State())
	}
}

func TestStateMachineQueryProcessing(t *testing.T) {
	sm := newStateMachine()
	sm.state = StateReady

	event, err := sm.Process(
		FrontendToBackend,
		smMessage(FrontendToBackend, FrontendQuery, []byte("SELECT 1\x00")),
	)
	if err != nil {
		t.Fatal(err)
	}

	if event.Kind != EventMessage {
		t.Fatalf("event = %v, want EventMessage", event.Kind)
	}
	if sm.State() != StateProcessing {
		t.Fatalf("state = %v, want StateProcessing", sm.State())
	}

	event, err = sm.Process(
		BackendToFrontend,
		smMessage(
			BackendToFrontend,
			BackendReadyForQuery,
			smReadyPayload('I'),
		),
	)
	if err != nil {
		t.Fatal(err)
	}

	if event.Kind != EventReadyForQuery {
		t.Fatalf("event = %v, want EventReadyForQuery", event.Kind)
	}
	if sm.State() != StateReady {
		t.Fatalf("state = %v, want StateReady", sm.State())
	}
}

func TestStateMachineCopyModes(t *testing.T) {
	tests := []struct {
		name          string
		response      byte
		wantState     ProtocolState
		frontendOK    byte
		checkFrontend bool
		backendOK     byte
	}{
		{
			name:          "copy in",
			response:      BackendCopyInResponse,
			wantState:     StateCopyIn,
			frontendOK:    FrontendCopyData,
			checkFrontend: true,
			backendOK:     BackendCommandComplete,
		},
		{
			name:      "copy out",
			response:  BackendCopyOutResponse,
			wantState: StateCopyOut,
			backendOK: BackendCopyData,
		},
		{
			name:          "copy both",
			response:      BackendCopyBothResponse,
			wantState:     StateCopyBoth,
			frontendOK:    FrontendCopyData,
			checkFrontend: true,
			backendOK:     BackendCopyData,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sm := newStateMachine()
			sm.state = StateProcessing

			event, err := sm.Process(
				BackendToFrontend,
				smMessage(BackendToFrontend, tc.response, nil),
			)
			if err != nil {
				t.Fatal(err)
			}

			if event.Kind != EventCopyStarted {
				t.Fatalf("event = %v, want EventCopyStarted", event.Kind)
			}

			if sm.State() != tc.wantState {
				t.Fatalf("state = %v, want %v", sm.State(), tc.wantState)
			}

			if tc.checkFrontend {
				_, err = sm.Process(
					FrontendToBackend,
					smMessage(FrontendToBackend, tc.frontendOK, nil),
				)
				if err != nil {
					t.Fatalf("frontend COPY message rejected: %v", err)
				}
			}

			_, err = sm.Process(
				BackendToFrontend,
				smMessage(BackendToFrontend, tc.backendOK, nil),
			)
			if err != nil {
				t.Fatalf("backend COPY message rejected: %v", err)
			}
		})
	}
}

func TestStateMachineCopyReturnsToReady(t *testing.T) {
	sm := newStateMachine()
	sm.state = StateCopyIn

	event, err := sm.Process(
		BackendToFrontend,
		smMessage(
			BackendToFrontend,
			BackendReadyForQuery,
			smReadyPayload('I'),
		),
	)
	if err != nil {
		t.Fatal(err)
	}

	if event.Kind != EventReadyForQuery {
		t.Fatalf("event = %v, want EventReadyForQuery", event.Kind)
	}
	if sm.State() != StateReady {
		t.Fatalf("state = %v, want StateReady", sm.State())
	}
}

func TestStateMachineTerminateClosesConnection(t *testing.T) {
	sm := newStateMachine()
	sm.state = StateReady

	event, err := sm.Process(
		FrontendToBackend,
		smMessage(FrontendToBackend, FrontendTerminate, nil),
	)
	if err != nil {
		t.Fatal(err)
	}

	if event.Kind != EventConnectionClosing {
		t.Fatalf("event = %v, want EventConnectionClosing", event.Kind)
	}
	if sm.State() != StateClosing {
		t.Fatalf("state = %v, want StateClosing", sm.State())
	}
}

func TestStateMachineRejectsUnexpectedMessages(t *testing.T) {
	tests := []struct {
		name      string
		state     ProtocolState
		direction Direction
		typ       byte
	}{
		{
			name:      "query before startup",
			state:     StateAwaitStartup,
			direction: FrontendToBackend,
			typ:       FrontendQuery,
		},
		{
			name:      "startup from backend",
			state:     StateAwaitStartup,
			direction: BackendToFrontend,
			typ:       BackendReadyForQuery,
		},
		{
			name:      "copy data outside COPY",
			state:     StateReady,
			direction: FrontendToBackend,
			typ:       FrontendCopyData,
		},
		{
			name:      "frontend copy data during COPY OUT",
			state:     StateCopyOut,
			direction: FrontendToBackend,
			typ:       FrontendCopyData,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sm := newStateMachine()
			sm.state = tc.state

			_, err := sm.Process(
				tc.direction,
				smMessage(tc.direction, tc.typ, nil),
			)

			if !errors.Is(err, ErrUnexpectedPacket) {
				t.Fatalf("error = %v, want ErrUnexpectedPacket", err)
			}
		})
	}
}

func TestStateMachineRejectsNilPacket(t *testing.T) {
	sm := newStateMachine()

	_, err := sm.Process(FrontendToBackend, nil)
	if !errors.Is(err, ErrUnexpectedPacket) {
		t.Fatalf("error = %v, want ErrUnexpectedPacket", err)
	}
}
