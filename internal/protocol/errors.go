package protocol

import "errors"

var (
	ErrInvalidLength      = errors.New("protocol: invalid message length")
	ErrMessageTooLarge    = errors.New("protocol: message exceeds configured limit")
	ErrMalformedStartup   = errors.New("protocol: malformed startup packet")
	ErrUnexpectedPacket   = errors.New("protocol: unexpected startup packet kind")
	ErrMalformedPayload   = errors.New("protocol: malformed message payload")
	ErrInvalidDirection   = errors.New("protocol: invalid message direction")
	ErrInvalidNegotiation = errors.New("protocol: invalid negotiation response")
)
