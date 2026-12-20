package protocol

import "fmt"

type stateMachine struct {
    state ProtocolState

    startupComplete bool
    authenticated   bool

    transactionStatus    byte
    hasTransactionStatus bool
}

func newStateMachine() *stateMachine {
	return &stateMachine{
		state: StateAwaitStartup,
	}
}

func (sm *stateMachine) Snapshot() ProtocolSnapshot {
    return ProtocolSnapshot{
        StartupComplete: sm.startupComplete,
        Authenticated:   sm.authenticated,
        ReadyForQuery:   sm.state == StateReady,
        Opaque:          sm.state == StateOpaque,
        Closing:         sm.state == StateClosing,

        TransactionStatus:    sm.transactionStatus,
        HasTransactionStatus: sm.hasTransactionStatus,
    }
}

func (sm *stateMachine) markReady(ready ReadyForQuery) {
    sm.state = StateReady
    sm.authenticated = true
    sm.transactionStatus = ready.TxStatus
    sm.hasTransactionStatus = true
}

func (sm *stateMachine) State() ProtocolState {
	return sm.state
}

func (sm *stateMachine) Process(
	direction Direction,
	packet *StreamPacket,
) (ProtocolEvent, error) {
	if packet == nil {
		return ProtocolEvent{}, fmt.Errorf(
			"%w: nil stream packet",
			ErrUnexpectedPacket,
		)
	}

	event := ProtocolEvent{
		Direction: direction,
	}

	switch packet.Kind {
	case StreamStartupPacket:
		return sm.processStartup(direction, packet, event)

	case StreamNegotiationResponse:
		return sm.processNegotiation(direction, packet, event)

	case StreamRegularMessage:
		return sm.processMessage(direction, packet, event)

	case StreamOpaqueBytes:
		if sm.state != StateOpaque {
			return event, fmt.Errorf(
				"%w: opaque bytes in state %s",
				ErrUnexpectedPacket,
				sm.state,
			)
		}

		event.Kind = EventOpaqueData
		event.Raw = packet.Raw

	default:
		return event, fmt.Errorf(
			"%w: unknown stream packet kind %d",
			ErrUnexpectedPacket,
			packet.Kind,
		)
	}

	event.State = sm.state
	return event, nil
}

func (sm *stateMachine) processStartup(
    direction Direction,
    packet *StreamPacket,
    event ProtocolEvent,
) (ProtocolEvent, error) {
    if direction != FrontendToBackend {
        return event, sm.unexpected("startup packet from backend")
    }

    if sm.state != StateAwaitStartup {
        return event, sm.unexpected("startup packet")
    }

    if packet.Startup == nil {
        return event, sm.unexpected("missing startup packet")
    }

    startup := packet.Startup

    switch startup.Kind {
    case StartupPacketMessage:
        if startup.Message == nil || startup.Request != nil {
            return event, sm.unexpected(
                "invalid startup message contents",
            )
        }

    case StartupPacketSSLRequest,
        StartupPacketGSSENCRequest,
        StartupPacketCancelRequest:

        if startup.Request == nil || startup.Message != nil {
            return event, sm.unexpected(
                "invalid startup request contents",
            )
        }

    default:
        return event, sm.unexpected("unknown startup packet kind")
    }

    event.Kind = EventStartupReceived
    event.Startup = startup

    switch startup.Kind {
    case StartupPacketSSLRequest,
        StartupPacketGSSENCRequest:
        sm.state = StateAwaitNegotiation

    case StartupPacketMessage:
        sm.startupComplete = true
        sm.state = StateAuthenticating

    case StartupPacketCancelRequest:
        sm.state = StateClosing
        event.Kind = EventConnectionClosing
    }

    event.State = sm.state
    return event, nil
}

func (sm *stateMachine) processNegotiation(
	direction Direction,
	packet *StreamPacket,
	event ProtocolEvent,
) (ProtocolEvent, error) {
	if direction != BackendToFrontend {
		return event, sm.unexpected("negotiation response from frontend")
	}

	if sm.state != StateAwaitNegotiation {
		return event, sm.unexpected("negotiation response")
	}

	response := packet.NegotiationResponse

	event.Kind = EventNegotiationResponse
	event.NegotiationResponse = response

	switch response {
	case 'N':
		// Encryption was rejected. The client may send another
		// negotiation request or the ordinary StartupMessage.
		sm.state = StateAwaitStartup

	case 'S', 'G':
		// Encryption was accepted.
		sm.state = StateOpaque

	default:
		return event, sm.unexpected("invalid negotiation response")
	}

	event.State = sm.state
	return event, nil
}

func (sm *stateMachine) processMessage(
	direction Direction,
	packet *StreamPacket,
	event ProtocolEvent,
) (ProtocolEvent, error) {
	if packet.Message == nil {
		return event, sm.unexpected("missing regular message")
	}

	msg := packet.Message
	event.Message = msg

	switch sm.state {
	case StateAuthenticating:
		return sm.processAuthentication(direction, msg, event)

	case StateReady:
		return sm.processReady(direction, msg, event)

	case StateProcessing:
		return sm.processProcessing(direction, msg, event)

	case StateCopyIn, StateCopyOut, StateCopyBoth:
		return sm.processCopy(direction, msg, event)

	default:
		return event, sm.unexpected("regular message")
	}
}

func (sm *stateMachine) processAuthentication(
	direction Direction,
	msg *Message,
	event ProtocolEvent,
) (ProtocolEvent, error) {
	if direction == FrontendToBackend {
		switch msg.Type {
		case FrontendPassword:
			event.Kind = EventAuthentication

		case FrontendTerminate:
			sm.state = StateClosing
			event.Kind = EventConnectionClosing

		default:
			return event, sm.unexpected("frontend message during authentication")
		}

		event.State = sm.state
		return event, nil
	}

	switch msg.Type {
	case BackendAuthentication:
		auth, err := DecodeAuthentication(msg.Payload)
		if err != nil {
			return event, err
		}

		if auth.Method == AuthOK {
			sm.authenticated = true
		}

		event.Kind = EventAuthentication
		event.Authentication = &auth

	case BackendParameterStatus:
		if _, err := DecodeParameterStatus(msg.Payload); err != nil {
			return event, err
		}
		event.Kind = EventMessage

	case BackendBackendKeyData:
		if _, err := DecodeBackendKeyData(msg.Payload); err != nil {
			return event, err
		}
		event.Kind = EventMessage

	case BackendErrorResponse:
		if _, err := DecodeErrorResponse(msg.Payload); err != nil {
			return event, err
		}
		event.Kind = EventMessage

	case BackendNoticeResponse:
		if _, err := DecodeErrorResponse(msg.Payload); err != nil {
			return event, err
		}
		event.Kind = EventMessage

	case BackendNegotiateProtocol:
		event.Kind = EventMessage

	case BackendReadyForQuery:
		ready, err := DecodeReadyForQuery(msg.Payload)
		if err != nil {
			return event, err
		}
		sm.markReady(ready)
		event.Kind = EventReadyForQuery
		event.ReadyForQuery = &ready

	default:
		return event, sm.unexpected("backend message during authentication")
	}

	event.State = sm.state
	return event, nil
}

func (sm *stateMachine) processReady(
	direction Direction,
	msg *Message,
	event ProtocolEvent,
) (ProtocolEvent, error) {
	if direction == BackendToFrontend {
		switch msg.Type {
		case BackendParameterStatus:
			if _, err := DecodeParameterStatus(msg.Payload); err != nil {
				return event, err
			}

		case BackendNoticeResponse:
			if _, err := DecodeErrorResponse(msg.Payload); err != nil {
				return event, err
			}

		case BackendNotification:
			// Add later.

		default:
			return event, sm.unexpected("backend message while ready")
		}

		event.Kind = EventMessage
		event.State = sm.state
		return event, nil
	}

	switch msg.Type {
	case FrontendTerminate:
		sm.state = StateClosing
		event.Kind = EventConnectionClosing

	case FrontendQuery,
		FrontendParse,
		FrontendBind,
		FrontendDescribe,
		FrontendExecute,
		FrontendClose,
		FrontendFlush,
		FrontendSync,
		FrontendFunctionCall:

		sm.state = StateProcessing
		sm.hasTransactionStatus = false

		event.Kind = EventMessage

	default:
		return event, sm.unexpected("frontend message while ready")
	}

	event.State = sm.state
	return event, nil
}

func (sm *stateMachine) processProcessing(
	direction Direction,
	msg *Message,
	event ProtocolEvent,
) (ProtocolEvent, error) {
	if direction == FrontendToBackend {
		switch msg.Type {
		case FrontendQuery,
			FrontendParse,
			FrontendBind,
			FrontendDescribe,
			FrontendExecute,
			FrontendClose,
			FrontendFlush,
			FrontendSync,
			FrontendFunctionCall:
			event.Kind = EventMessage

		case FrontendTerminate:
			sm.state = StateClosing
			event.Kind = EventConnectionClosing

		default:
			return event, sm.unexpected("frontend message while processing")
		}

		event.State = sm.state
		return event, nil
	}

	switch msg.Type {
	case BackendCopyInResponse:
		sm.state = StateCopyIn
		event.Kind = EventCopyStarted

	case BackendCopyOutResponse:
		sm.state = StateCopyOut
		event.Kind = EventCopyStarted

	case BackendCopyBothResponse:
		sm.state = StateCopyBoth
		event.Kind = EventCopyStarted

	case BackendReadyForQuery:
		ready, err := DecodeReadyForQuery(msg.Payload)
		if err != nil {
			return event, err
		}
		sm.markReady(ready)
		event.Kind = EventReadyForQuery
		event.ReadyForQuery = &ready

	default:
		if !isBackendProcessingMessage(msg.Type) {
			return event, sm.unexpected("backend message while processing")
		}

		if err := validateBackendPayload(msg); err != nil {
			return event, err
		}

		event.Kind = EventMessage
	}

	event.State = sm.state
	return event, nil
}

func (sm *stateMachine) processCopy(
    direction Direction,
    msg *Message,
    event ProtocolEvent,
) (ProtocolEvent, error) {
    switch direction {
	case BackendToFrontend:
		if msg.Type == BackendReadyForQuery {
			ready, err := DecodeReadyForQuery(msg.Payload)
			if err != nil {
				return event, err
			}

			sm.markReady(ready)

			event.Kind = EventReadyForQuery
			event.ReadyForQuery = &ready
			event.State = sm.state

			return event, nil
		}

        switch sm.state {
        case StateCopyIn:
            switch msg.Type {
            case BackendCommandComplete,
                BackendErrorResponse,
                BackendNoticeResponse,
                BackendParameterStatus:

            default:
                return event, sm.unexpected(
                    "backend message during COPY IN",
                )
            }

        case StateCopyOut:
            switch msg.Type {
            case BackendCopyData,
                BackendCopyDone,
                BackendCommandComplete,
                BackendErrorResponse,
                BackendNoticeResponse,
                BackendParameterStatus:

            default:
                return event, sm.unexpected(
                    "backend message during COPY OUT",
                )
            }

        case StateCopyBoth:
            switch msg.Type {
            case BackendCopyData,
                BackendCopyDone,
                BackendCommandComplete,
                BackendErrorResponse,
                BackendNoticeResponse,
                BackendParameterStatus:

		

            default:
                return event, sm.unexpected(
                    "backend message during COPY BOTH",
                )
            }
		
		default:
			return event, sm.unexpected("backend message during COPY")
        }

        if err := validateBackendPayload(msg); err != nil {
            return event, err
        }

    case FrontendToBackend:
        switch sm.state {
        case StateCopyIn:
            switch msg.Type {
            case FrontendCopyData,
                FrontendCopyDone,
                FrontendCopyFail,
                FrontendTerminate:
            default:
                return event, sm.unexpected(
                    "frontend message during COPY IN",
                )
            }

        case StateCopyOut:
            if msg.Type != FrontendTerminate {
                return event, sm.unexpected(
                    "frontend message during COPY OUT",
                )
            }

        case StateCopyBoth:
            switch msg.Type {
            case FrontendCopyData,
                FrontendCopyDone,
                FrontendCopyFail,
                FrontendTerminate:
            default:
                return event, sm.unexpected(
                    "frontend message during COPY BOTH",
                )
            }
        }

        if msg.Type == FrontendTerminate {
            sm.state = StateClosing
            event.Kind = EventConnectionClosing
            event.State = sm.state
            return event, nil
        }

    default:
        return event, ErrInvalidDirection
    }

    event.Kind = EventMessage
    event.State = sm.state
    return event, nil
}

func isBackendProcessingMessage(messageType byte) bool {
	switch messageType {
	case BackendParseComplete,
		BackendBindComplete,
		BackendCloseComplete,
		BackendNoData,
		BackendParameterDescription,
		BackendRowDescription,
		BackendDataRow,
		BackendCommandComplete,
		BackendErrorResponse,
		BackendNoticeResponse,
		BackendNotification,
		BackendParameterStatus,
		BackendBackendKeyData,
		BackendPortalSuspended,
		BackendEmptyQueryResponse,
		BackendFunctionCallResponse,
		BackendNegotiateProtocol:
		return true
	default:
		return false
	}
}

func validateBackendPayload(msg *Message) error {
	switch msg.Type {
	case BackendParameterStatus:
		_, err := DecodeParameterStatus(msg.Payload)
		return err

	case BackendBackendKeyData:
		_, err := DecodeBackendKeyData(msg.Payload)
		return err

	case BackendErrorResponse, BackendNoticeResponse:
		_, err := DecodeErrorResponse(msg.Payload)
		return err

	default:
		return nil
	}
}

func (sm *stateMachine) unexpected(description string) error {
	return fmt.Errorf(
		"%w: %s in state %s",
		ErrUnexpectedPacket,
		description,
		sm.state,
	)
}
