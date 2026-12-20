package protocol

type ProtocolState uint8

const (
	StateAwaitStartup ProtocolState = iota
	StateAwaitNegotiation
	StateAuthenticating
	StateReady
	StateProcessing
	StateCopyIn
	StateCopyOut
	StateCopyBoth
	StateOpaque
	StateClosing
)

func (s ProtocolState) String() string {
	switch s {
	case StateAwaitStartup:
		return "await_startup"
	case StateAwaitNegotiation:
		return "await_negotiation"
	case StateAuthenticating:
		return "authenticating"
	case StateReady:
		return "ready"
	case StateProcessing:
		return "processing"
	case StateCopyIn:
		return "copy_in"
	case StateCopyOut:
		return "copy_out"
	case StateCopyBoth:
		return "copy_both"
	case StateOpaque:
		return "opaque"
	case StateClosing:
		return "closing"
	default:
		return "unknown"
	}
}

type ProtocolEventKind uint8

const (
	EventStartupReceived ProtocolEventKind = iota
	EventNegotiationResponse
	EventAuthentication
	EventMessage
	EventReadyForQuery
	EventCopyStarted
	EventConnectionClosing
	EventOpaqueData
)

type ProtocolEvent struct {
	Kind      ProtocolEventKind
	Direction Direction

	Startup             *StartupPacket
	Message             *Message
	NegotiationResponse byte
	Authentication      *Authentication
	ReadyForQuery       *ReadyForQuery

	// For opaque traffic.
	Raw []byte

	// State after processing this event.
	State ProtocolState
}

type ProtocolSnapshot struct {
    StartupComplete bool
    Authenticated   bool
    ReadyForQuery   bool
    Opaque          bool
    Closing         bool

    TransactionStatus    byte
    HasTransactionStatus bool
}