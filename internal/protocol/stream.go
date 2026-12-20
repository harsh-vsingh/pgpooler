package protocol

import (
	"encoding/binary"
	"fmt"
)

type FramingMode uint8

const (
	FramingStartup     FramingMode = iota
	FramingRegular
	FramingNegotiation
	FramingOpaque
	FramingPaused
)

type StreamPacketKind uint8

const (
	StreamStartupPacket StreamPacketKind = iota
	StreamRegularMessage
	StreamNegotiationResponse
	StreamOpaqueBytes
)

type StreamPacket struct {
	Kind                StreamPacketKind
	Startup             *StartupPacket
	Message             *Message
	NegotiationResponse byte
	Raw                 []byte
}

// StreamParserreassembles frames from TCP chunks.
// A parser instance belongs to exactly one direction.
// Not safe for concurrent use.
type StreamParser struct {
	direction Direction
	mode      FramingMode
	buffer    []byte
}

func NewStreamParser(direction Direction, mode FramingMode) *StreamParser {
	return &StreamParser{
		direction: direction,
		mode:      mode,
	}
}

func (p *StreamParser) SetMode(mode FramingMode) {
	p.mode = mode
}

// Feed appends data and returns exactly one frame.
// Incomplete trailing bytes remain buffered.
func (p *StreamParser) Feed(data []byte) (*StreamPacket, error) {
	if p.direction != FrontendToBackend && p.direction != BackendToFrontend {
		return nil, ErrInvalidDirection
	}
	if len(data) > 0 {
		p.buffer = append(p.buffer, data...)
	}
	if len(p.buffer) > int(MaxBufferSize) {
		return nil, fmt.Errorf("%w: buffered %d bytes > %d", ErrMessageTooLarge, len(p.buffer), MaxBufferSize)
	}


	switch p.mode {
		case FramingStartup:
			if p.direction != FrontendToBackend {
				return nil, fmt.Errorf("%w: startup packet in backend-to-frontend direction", ErrInvalidDirection)
			}

			if len(p.buffer) < 4 {
				return nil, nil
			}

			length := binary.BigEndian.Uint32(p.buffer[:4])
			if length < 8 {
				return nil, fmt.Errorf("%w: startup length %d", ErrInvalidLength, length)
			}
			if length > MaxStartupLength {
				return nil, fmt.Errorf("%w: startup length %d > %d", ErrMessageTooLarge, length, MaxStartupLength)
			}
			if uint64(len(p.buffer)) < uint64(length) {
				return nil, nil
			}

			raw := append([]byte(nil), p.buffer[:int(length)]...)
			startup, err := decodeStartupPacket(raw, p.direction)
			if err != nil {
				return nil, err
			}
			packet := StreamPacket{
				Kind:    StreamStartupPacket,
				Startup: &startup,
				Raw:     raw,
			}
			p.consume(int(length))
			return &packet, nil

		case FramingRegular:
			if len(p.buffer) < 5 {
				return nil, nil
			}

			length := binary.BigEndian.Uint32(p.buffer[1:5])
			if length < 4 {
				return nil, fmt.Errorf("%w: regular message length %d", ErrInvalidLength, length)
			}
			if length > MaxMessageLength {
				return nil, fmt.Errorf("%w: regular message length %d > %d", ErrMessageTooLarge, length, MaxMessageLength)
			}

			frameLen := uint64(1) + uint64(length)
			if uint64(len(p.buffer)) < frameLen {
				return nil, nil
			}

			raw := append([]byte(nil), p.buffer[:int(frameLen)]...)
			msg := Message{
				Type:      raw[0],
				Length:    length,
				Payload:   raw[5:],
				Raw:       raw,
				Direction: p.direction,
			}
			packet := StreamPacket{
				Kind:    StreamRegularMessage,
				Message: &msg,
				Raw:     raw,
			}
			p.consume(int(frameLen))
			return &packet, nil

		case FramingNegotiation:
			if p.direction != BackendToFrontend {
				return nil, fmt.Errorf("%w: negotiation response in frontend-to-backend direction", ErrInvalidDirection)
			}

			if len(p.buffer) < 1 {
				return nil, nil
			}
			b := p.buffer[0]
			if b != 'S' && b != 'N' && b != 'G' {
				return nil, fmt.Errorf("%w: %q", ErrInvalidNegotiation, b)
			}
			raw := []byte{b}
			packet := StreamPacket{
				Kind:                StreamNegotiationResponse,
				NegotiationResponse: b,
				Raw:                 raw,
			}
			p.consume(1)
			return &packet, nil

		case FramingOpaque:
			if len(p.buffer) == 0 {
				return nil, nil
			}
			raw := append([]byte(nil), p.buffer...)
			packet := StreamPacket{Kind: StreamOpaqueBytes, Raw: raw}
			p.buffer = p.buffer[:0]
			return &packet, nil

		case FramingPaused:
			return nil, nil

		default:
			return nil, fmt.Errorf("protocol: unknown framing mode %d", p.mode)
	}
}

func (p *StreamParser) consume(n int) {
	copy(p.buffer, p.buffer[n:])
	p.buffer = p.buffer[:len(p.buffer)-n]
}
