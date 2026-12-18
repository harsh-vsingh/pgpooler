package protocol

type Message struct {
	Type      byte
	Length    uint32
	Payload   []byte
	Raw       []byte
	Direction bool // backend -> client = true
}

type StartupMessage struct {
	Length     uint32
	Protocol    uint32
	Parameters map[string]string
	Raw        []byte
	Direction  bool // backend -> client = true
}

const (
    minMessageLength = 4
    maxMessageLength = 16 * 1024 * 1024
	minStartupMessageLength = 8
)