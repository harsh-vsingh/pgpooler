package protocol

import (
	"bytes"
	"encoding/binary"
	"fmt"
)

// decodeStartupPacket classifies and decodes one complete startup frame.
func decodeStartupPacket(raw []byte, direction Direction) (StartupPacket, error) {
	var packet StartupPacket
	if direction != FrontendToBackend && direction != BackendToFrontend {
		return packet, ErrInvalidDirection
	}
	if len(raw) < 8 {
		return packet, fmt.Errorf("%w: startup packet too short", ErrInvalidLength)
	}

	length := binary.BigEndian.Uint32(raw[:4])
	if uint64(length) != uint64(len(raw)) {
		return packet, fmt.Errorf("%w: declared startup length %d, actual %d", ErrInvalidLength, length, len(raw))
	}

	code := binary.BigEndian.Uint32(raw[4:8])
	packet.Raw = raw

	switch code {
	case SSLRequestCode:
		if length != 8 {
			return StartupPacket{}, fmt.Errorf("%w: SSLRequest must be 8 bytes", ErrInvalidLength)
		}
		packet.Kind = StartupPacketSSLRequest
		packet.Request = &StartupRequest{
			Length: length, Code: code, Raw: raw, Direction: direction,
		}

	case GSSENCRequestCode:
		if length != 8 {
			return StartupPacket{}, fmt.Errorf("%w: GSSENCRequest must be 8 bytes", ErrInvalidLength)
		}
		packet.Kind = StartupPacketGSSENCRequest
		packet.Request = &StartupRequest{
			Length: length, Code: code, Raw: raw, Direction: direction,
		}

	case CancelRequestCode:
		secretLen := len(raw) - 12
		if secretLen < 4 || secretLen > MaxCancelSecretKeyLength {
			return StartupPacket{}, fmt.Errorf("%w: invalid CancelRequest secret-key length %d", ErrInvalidLength, secretLen)
		}
		packet.Kind = StartupPacketCancelRequest
		packet.Request = &StartupRequest{
			Length:    length,
			Code:      code,
			ProcessID: binary.BigEndian.Uint32(raw[8:12]),
			SecretKey: raw[12:],
			Raw:       raw,
			Direction: direction,
		}

	default:
		startup, err := parseStartupMessage(raw, direction)
		if err != nil {
			return StartupPacket{}, err
		}
		packet.Kind = StartupPacketMessage
		packet.Message = &startup
	}

	return packet, nil
}

func parseStartupMessage(raw []byte, direction Direction) (StartupMessage, error) {
	var msg StartupMessage
	if len(raw) < 9 {
		return msg, fmt.Errorf("%w: startup packet too short", ErrMalformedStartup)
	}

	length := binary.BigEndian.Uint32(raw[:4])
	if uint64(length) != uint64(len(raw)) {
		return msg, fmt.Errorf("%w: declared length %d, actual %d", ErrInvalidLength, length, len(raw))
	}

	msg.Length = length
	msg.Protocol = binary.BigEndian.Uint32(raw[4:8])
	msg.Direction = direction
	msg.Raw = raw

	params, err := parseStartupParameters(raw[8:])
	if err != nil {
		return StartupMessage{}, err
	}
	if _, ok := params["user"]; !ok {
		return StartupMessage{}, fmt.Errorf("%w: required parameter %q is missing", ErrMalformedStartup, "user")
	}
	msg.Parameters = params
	return msg, nil
}

func parseStartupParameters(data []byte) (map[string]string, error) {
	params := make(map[string]string)
	if len(data) == 0 || data[len(data)-1] != 0 {
		return nil, fmt.Errorf("%w: missing final parameter-list terminator", ErrMalformedStartup)
	}

	for pos := 0; pos < len(data); {
		keyEndRel := bytes.IndexByte(data[pos:], 0)
		if keyEndRel < 0 {
			return nil, fmt.Errorf("%w: unterminated parameter name", ErrMalformedStartup)
		}
		if keyEndRel == 0 {
			if pos != len(data)-1 {
				return nil, fmt.Errorf("%w: bytes after final terminator", ErrMalformedStartup)
			}
			if len(params) == 0 {
				return nil, fmt.Errorf("%w: no startup parameters", ErrMalformedStartup)
			}
			return params, nil
		}

		key := string(data[pos : pos+keyEndRel])
		pos += keyEndRel + 1

		valueEndRel := bytes.IndexByte(data[pos:], 0)
		if valueEndRel < 0 {
			return nil, fmt.Errorf("%w: unterminated value for parameter %q", ErrMalformedStartup, key)
		}
		params[key] = string(data[pos : pos+valueEndRel])
		pos += valueEndRel + 1
	}

	return nil, fmt.Errorf("%w: missing final empty string", ErrMalformedStartup)
}
