package protocol

// Message direction
type Direction uint8

const (
	FrontendToBackend Direction = iota
	BackendToFrontend
)

func (d Direction) String() string {
	switch d {
	case FrontendToBackend:
		return "frontend->backend"
	case BackendToFrontend:
		return "backend->frontend"
	default:
		return "unknown"
	}
}

// Message and packet structures
type Message struct {
	Type      byte
	Length    uint32
	Payload   []byte
	Raw       []byte
	Direction Direction
}

type StartupMessage struct {
	Length     uint32
	Protocol   uint32
	Parameters map[string]string
	Raw        []byte
	Direction  Direction
}

type StartupRequest struct {
	Length    uint32
	Code      uint32
	ProcessID uint32
	SecretKey []byte
	Raw       []byte
	Direction Direction
}

type StartupPacketKind uint8

const (
	StartupPacketMessage StartupPacketKind = iota
	StartupPacketSSLRequest
	StartupPacketGSSENCRequest
	StartupPacketCancelRequest
)

type StartupPacket struct {
	Kind    StartupPacketKind
	Message *StartupMessage
	Request *StartupRequest
	Raw     []byte
}

// Configs
const (
	MaxMessageLength         uint32 = 64 << 20  // 64 MiB
	MaxStartupLength         uint32 = 1 << 20   // 1 MiB
	MaxBufferSize            uint32 = 512 << 20 // 512 MiB
	MaxCancelSecretKeyLength        = 256
)

// Protocol version numbers.
const (
	ProtocolVersion30 uint32 = 0x00030000
	ProtocolVersion32 uint32 = 0x00030002
)

// Request codes
const (
	SSLRequestCode    uint32 = 80877103
	CancelRequestCode uint32 = 80877102
	GSSENCRequestCode uint32 = 80877104
)

// Frontend message type bytes.
const (
	FrontendBind         byte = 'B'
	FrontendClose        byte = 'C'
	FrontendDescribe     byte = 'D'
	FrontendExecute      byte = 'E'
	FrontendFunctionCall byte = 'F'
	FrontendFlush        byte = 'H'
	FrontendParse        byte = 'P'
	FrontendQuery        byte = 'Q'
	FrontendSync         byte = 'S'
	FrontendTerminate    byte = 'X'
	FrontendCopyData     byte = 'd'
	FrontendCopyDone     byte = 'c'
	FrontendCopyFail     byte = 'f'
	FrontendPassword     byte = 'p'
)

// Backend message type bytes.
const (
	BackendAuthentication       byte = 'R'
	BackendBackendKeyData       byte = 'K'
	BackendReadyForQuery        byte = 'Z'
	BackendRowDescription       byte = 'T'
	BackendDataRow              byte = 'D'
	BackendCommandComplete      byte = 'C'
	BackendErrorResponse        byte = 'E'
	BackendNoticeResponse       byte = 'N'
	BackendParameterStatus      byte = 'S'
	BackendNotification         byte = 'A'
	BackendParseComplete        byte = '1'
	BackendBindComplete         byte = '2'
	BackendCloseComplete        byte = '3'
	BackendNoData               byte = 'n'
	BackendParameterDescription byte = 't'
	BackendCopyInResponse       byte = 'G'
	BackendCopyOutResponse      byte = 'H'
	BackendCopyBothResponse     byte = 'W'
	BackendCopyData             byte = 'd'
	BackendCopyDone             byte = 'c'
	BackendPortalSuspended      byte = 's'
	BackendEmptyQueryResponse   byte = 'I'
	BackendFunctionCallResponse byte = 'V'
	BackendNegotiateProtocol    byte = 'v'
)

// Authentication request codes.
const (
	AuthOK                uint32 = 0
	AuthKerberosV5        uint32 = 2
	AuthCleartextPassword uint32 = 3
	AuthMD5Password       uint32 = 5
	AuthSCMCredential     uint32 = 6
	AuthGSS               uint32 = 7
	AuthGSSContinue       uint32 = 8
	AuthSSPI              uint32 = 9
	AuthSASL              uint32 = 10
	AuthSASLContinue      uint32 = 11
	AuthSASLFinal         uint32 = 12
)
