package protocol

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
)

func ReadMessage(r io.Reader, direction bool) (Message, error) {
	var msg Message

	typeBuf := make([]byte, 1)
	_, err := io.ReadFull(r, typeBuf)
	if err != nil {
		return msg, err
	}
	msg.Type = typeBuf[0]

	lengthBuf := make([]byte, 4)
	_, err = io.ReadFull(r, lengthBuf)
	if err != nil {
		return msg, err
	}
	msg.Length = binary.BigEndian.Uint32(lengthBuf)

	if msg.Length < minMessageLength || msg.Length > maxMessageLength {
		return msg, fmt.Errorf("invalid message length: %d", msg.Length)
	}

	playloadBuf := make([]byte, msg.Length-4)
	_, err = io.ReadFull(r, playloadBuf)
	if err != nil {
		return msg, err
	}
	msg.Payload = playloadBuf

	msg.Raw = make([]byte, 1+msg.Length)
	msg.Raw[0] = msg.Type
	copy(msg.Raw[1:5], lengthBuf)
	copy(msg.Raw[5:], playloadBuf)

	msg.Direction = direction

	return msg, nil
}

func WriteMessage(w io.Writer, msg *Message) error {
	_, err := io.Copy(w, bytes.NewReader(msg.Raw))
	return err
}

func ReadStartupMessage(r io.Reader, direction bool) (StartupMessage, error) {
	var msg StartupMessage

	lengthBuf := make([]byte, 4)
	_, err := io.ReadFull(r, lengthBuf)
	if err != nil {
		return msg, err
	}
	msg.Length = binary.BigEndian.Uint32(lengthBuf)

	if msg.Length < minStartupMessageLength || msg.Length > maxMessageLength {
		return msg, fmt.Errorf("invalid message length: %d", msg.Length)
	}

	protocolBuf := make([]byte, 4)
	_, err = io.ReadFull(r, protocolBuf)
	if err != nil {
		return msg, err
	}
	msg.Protocol = binary.BigEndian.Uint32(protocolBuf)

	msg.Parameters = make(map[string]string)
	paramBuf := make([]byte, msg.Length-8)
	_, err = io.ReadFull(r, paramBuf)
	if err != nil {
		return msg, err
	}

	for len(paramBuf) > 0 {
		keyEnd := bytes.IndexByte(paramBuf, 0)
		if keyEnd == -1 {
			break
		}

		key := string(paramBuf[:keyEnd])
		paramBuf = paramBuf[keyEnd+1:]

		valueEnd := bytes.IndexByte(paramBuf[keyEnd+1:], 0)
		if valueEnd == -1 {
			break
		}

		value := string(paramBuf[:valueEnd])
		paramBuf = paramBuf[valueEnd+1:]

		msg.Parameters[key] = value
	}

	msg.Raw = make([]byte, 4+4+len(paramBuf))
	copy(msg.Raw[0:4], lengthBuf)
	copy(msg.Raw[4:8], protocolBuf)
	copy(msg.Raw[8:], paramBuf)

	msg.Direction = direction

	return msg, nil
}

func WriteStartupMessage(w io.Writer, msg *StartupMessage) error {
	_, err := io.Copy(w, bytes.NewReader(msg.Raw))
	return err
}
