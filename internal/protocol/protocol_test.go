package protocol

import (
	"bytes"
	"encoding/binary"
	"sort"
	"testing"
)

func TestStreamParserBuildsRegularMessages(t *testing.T) {
	wire := testMessageFrame(FrontendQuery, []byte("SELECT 1\x00"))
	parser := NewStreamParser(FrontendToBackend, FramingRegular)

	got, err := parser.Feed(wire)
	if err != nil {
		t.Fatal(err)
	}
	if got == nil {
		t.Fatal("expected a packet")
	}
	if got.Kind != StreamRegularMessage || got.Message == nil {
		t.Fatalf("unexpected packet: %#v", got)
	}

	msg := got.Message
	if msg.Type != FrontendQuery {
		t.Errorf("type = %q, want %q", msg.Type, FrontendQuery)
	}
	if msg.Length != uint32(4+len("SELECT 1\x00")) {
		t.Errorf("length = %d, want %d", msg.Length, 4+len("SELECT 1\x00"))
	}
	if msg.Direction != FrontendToBackend {
		t.Errorf("direction = %v, want FrontendToBackend", msg.Direction)
	}
	if !bytes.Equal(msg.Payload, []byte("SELECT 1\x00")) {
		t.Errorf("payload = %q, want %q", msg.Payload, "SELECT 1\x00")
	}
	if !bytes.Equal(got.Raw, wire) || !bytes.Equal(msg.Raw, wire) {
		t.Fatal("raw message bytes changed")
	}

	if len(parser.buffer) != 0 {
		t.Errorf("buffer contains %d bytes after consuming frame", len(parser.buffer))
	}
}

func TestStreamParserHandlesFragmentedMessages(t *testing.T) {
	wire := testMessageFrame(FrontendQuery, []byte("SELECT 1\x00"))
	parser := NewStreamParser(FrontendToBackend, FramingRegular)

	fragments := [][]byte{
		wire[:1],
		wire[1:3],
		wire[3:5],
		wire[5:8],
		wire[8:],
	}

	for i, fragment := range fragments {
		packet, err := parser.Feed(fragment)
		if err != nil {
			t.Fatalf("fragment %d: unexpected error: %v", i, err)
		}

		if i != len(fragments)-1 && packet != nil {
			t.Fatalf("fragment %d: got packet before frame was complete", i)
		}

		if i == len(fragments)-1 {
			if packet == nil {
				t.Fatal("expected packet after final fragment")
			}
			if !bytes.Equal(packet.Raw, wire) {
				t.Fatal("reassembled frame differs from original")
			}
		}
	}

	if len(parser.buffer) != 0 {
		t.Errorf("buffer not empty after complete frame: %d bytes", len(parser.buffer))
	}
}

func TestStreamParserReturnsOneFramePerCall(t *testing.T) {
	one := testMessageFrame(FrontendQuery, []byte("SELECT 1\x00"))
	two := testMessageFrame(FrontendSync, nil)
	three := testMessageFrame(FrontendTerminate, nil)

	combined := make([]byte, 0, len(one)+len(two)+len(three))
	combined = append(combined, one...)
	combined = append(combined, two...)
	combined = append(combined, three...)

	parser := NewStreamParser(FrontendToBackend, FramingRegular)

	// First call should return only the first frame.
	packet, err := parser.Feed(combined)
	if err != nil {
		t.Fatal(err)
	}
	if packet == nil || packet.Message.Type != FrontendQuery {
		t.Fatalf("first packet = %#v, want Query", packet)
	}

	if !bytes.Equal(parser.buffer, append(append([]byte(nil), two...), three...)) {
		t.Fatal("remaining frames were not preserved in buffer")
	}

	// Second call processes the already-buffered second frame.
	packet, err = parser.Feed(nil)
	if err != nil {
		t.Fatal(err)
	}
	if packet == nil || packet.Message.Type != FrontendSync {
		t.Fatalf("second packet = %#v, want Sync", packet)
	}

	// Third call processes the third frame.
	packet, err = parser.Feed(nil)
	if err != nil {
		t.Fatal(err)
	}
	if packet == nil || packet.Message.Type != FrontendTerminate {
		t.Fatalf("third packet = %#v, want Terminate", packet)
	}

	// No more frames should be available.
	packet, err = parser.Feed(nil)
	if err != nil {
		t.Fatal(err)
	}
	if packet != nil {
		t.Fatalf("expected no packet, got %#v", packet)
	}

	if len(parser.buffer) != 0 {
		t.Errorf("buffer contains %d unexpected bytes", len(parser.buffer))
	}
}

func TestStartupPacketDecoding(t *testing.T) {
	wire := testStartupFrame(ProtocolVersion30, map[string]string{
		"user":     "postgres",
		"database": "app",
	})

	parser := NewStreamParser(FrontendToBackend, FramingStartup)

	packet, err := parser.Feed(wire)
	if err != nil {
		t.Fatal(err)
	}
	if packet == nil {
		t.Fatal("expected startup packet")
	}
	if packet.Kind != StreamStartupPacket || packet.Startup == nil {
		t.Fatalf("unexpected packet: %#v", packet)
	}

	startup := packet.Startup
	if startup.Kind != StartupPacketMessage || startup.Message == nil {
		t.Fatalf("unexpected startup message: %#v", startup)
	}

	if startup.Message.Protocol != ProtocolVersion30 {
		t.Errorf("protocol = %#x, want %#x", startup.Message.Protocol, ProtocolVersion30)
	}
	if startup.Message.Parameters["user"] != "postgres" {
		t.Errorf("user = %q, want postgres", startup.Message.Parameters["user"])
	}
	if startup.Message.Parameters["database"] != "app" {
		t.Errorf("database = %q, want app", startup.Message.Parameters["database"])
	}
	if !bytes.Equal(packet.Raw, wire) {
		t.Fatal("startup raw bytes changed")
	}
}

func TestSpecialStartupPackets(t *testing.T) {
	tests := []struct {
		name string
		code uint32
		kind StartupPacketKind
	}{
		{
			name: "SSLRequest",
			code: SSLRequestCode,
			kind: StartupPacketSSLRequest,
		},
		{
			name: "GSSENCRequest",
			code: GSSENCRequestCode,
			kind: StartupPacketGSSENCRequest,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			wire := testSpecialStartupFrame(tc.code)
			parser := NewStreamParser(FrontendToBackend, FramingStartup)

			packet, err := parser.Feed(wire)
			if err != nil {
				t.Fatal(err)
			}
			if packet == nil || packet.Startup == nil {
				t.Fatalf("expected startup packet, got %#v", packet)
			}
			if packet.Startup.Kind != tc.kind {
				t.Errorf("kind = %v, want %v", packet.Startup.Kind, tc.kind)
			}
			if !bytes.Equal(packet.Raw, wire) {
				t.Fatal("raw bytes changed")
			}
		})
	}
}

func TestCancelRequestDecoding(t *testing.T) {
	wire := make([]byte, 16)
	binary.BigEndian.PutUint32(wire[:4], 16)
	binary.BigEndian.PutUint32(wire[4:8], CancelRequestCode)
	binary.BigEndian.PutUint32(wire[8:12], 42)
	copy(wire[12:], []byte{1, 2, 3, 4})

	parser := NewStreamParser(FrontendToBackend, FramingStartup)

	packet, err := parser.Feed(wire)
	if err != nil {
		t.Fatal(err)
	}
	if packet == nil || packet.Startup == nil {
		t.Fatalf("expected startup packet, got %#v", packet)
	}

	startup := packet.Startup
	if startup.Kind != StartupPacketCancelRequest || startup.Request == nil {
		t.Fatalf("unexpected startup packet: %#v", startup)
	}

	if startup.Request.ProcessID != 42 {
		t.Errorf("process ID = %d, want 42", startup.Request.ProcessID)
	}
	if !bytes.Equal(startup.Request.SecretKey, []byte{1, 2, 3, 4}) {
		t.Errorf("unexpected secret key: %v", startup.Request.SecretKey)
	}
}

func TestStartupPacketStopsBeforeParsingBufferedNextMode(t *testing.T) {
	startup := testStartupFrame(ProtocolVersion30, map[string]string{
		"user": "postgres",
	})
	query := testMessageFrame(FrontendQuery, []byte("SELECT 1\x00"))

	combined := append(append([]byte(nil), startup...), query...)

	parser := NewStreamParser(FrontendToBackend, FramingStartup)

	packet, err := parser.Feed(combined)
	if err != nil {
		t.Fatal(err)
	}
	if packet == nil || packet.Kind != StreamStartupPacket {
		t.Fatalf("expected startup packet, got %#v", packet)
	}

	// The query must remain buffered until the coordinator changes modes.
	if !bytes.Equal(parser.buffer, query) {
		t.Fatal("query bytes were consumed before mode transition")
	}

	parser.SetMode(FramingRegular)

	packet, err = parser.Feed(nil)
	if err != nil {
		t.Fatal(err)
	}
	if packet == nil || packet.Kind != StreamRegularMessage {
		t.Fatalf("expected regular message, got %#v", packet)
	}
	if packet.Message.Type != FrontendQuery {
		t.Errorf("type = %q, want Query", packet.Message.Type)
	}
}

func TestStreamParserRejectsInvalidLengths(t *testing.T) {
	tests := []struct {
		name      string
		mode      FramingMode
		direction Direction
		wire      []byte
	}{
		{
			name:      "regular length below minimum",
			mode:      FramingRegular,
			direction: FrontendToBackend,
			wire:      []byte{'Q', 0, 0, 0, 3},
		},
		{
			name:      "regular length above maximum",
			mode:      FramingRegular,
			direction: FrontendToBackend,
			wire:      testLengthHeader('Q', MaxMessageLength+1),
		},
		{
			name:      "startup length below minimum",
			mode:      FramingStartup,
			direction: FrontendToBackend,
			wire:      testStartupLengthHeader(7),
		},
		{
			name:      "startup length above maximum",
			mode:      FramingStartup,
			direction: FrontendToBackend,
			wire:      testStartupLengthHeader(MaxStartupLength + 1),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			parser := NewStreamParser(tc.direction, tc.mode)

			packet, err := parser.Feed(tc.wire)
			if err == nil {
				t.Fatalf("expected error, got packet %#v", packet)
			}
		})
	}
}

func TestStreamParserRejectsInvalidDirections(t *testing.T) {
	tests := []struct {
		name      string
		direction Direction
		mode      FramingMode
		data      []byte
	}{
		{
			name:      "invalid direction",
			direction: Direction(255),
			mode:      FramingRegular,
			data:      []byte{1},
		},
		{
			name:      "startup from backend",
			direction: BackendToFrontend,
			mode:      FramingStartup,
			data:      make([]byte, 8),
		},
		{
			name:      "negotiation from frontend",
			direction: FrontendToBackend,
			mode:      FramingNegotiation,
			data:      []byte{'S'},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			parser := NewStreamParser(tc.direction, tc.mode)

			_, err := parser.Feed(tc.data)
			if err == nil {
				t.Fatal("expected direction error")
			}
		})
	}
}

func TestStartupPacketRejectsMalformedPayloads(t *testing.T) {
	tests := []struct {
		name string
		wire []byte
	}{
		{
			name: "missing user parameter",
			wire: testStartupFrame(ProtocolVersion30, map[string]string{
				"database": "app",
			}),
		},
		{
			name: "empty parameter list",
			wire: testStartupFrame(ProtocolVersion30, map[string]string{}),
		},
		{
			name: "invalid SSLRequest length",
			wire: testSpecialStartupFrameWithLength(SSLRequestCode, 12),
		},
		{
			name: "invalid GSSENCRequest length",
			wire: testSpecialStartupFrameWithLength(GSSENCRequestCode, 12),
		},
		{
			name: "CancelRequest secret key too short",
			wire: testCancelRequestFrame(42, nil),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			parser := NewStreamParser(FrontendToBackend, FramingStartup)

			_, err := parser.Feed(tc.wire)
			if err == nil {
				t.Fatal("expected malformed startup error")
			}
		})
	}
}

func TestNegotiationMode(t *testing.T) {
	tests := []byte{'S', 'N', 'G'}

	for _, response := range tests {
		t.Run(string(response), func(t *testing.T) {
			parser := NewStreamParser(BackendToFrontend, FramingNegotiation)

			packet, err := parser.Feed([]byte{response, 1, 2, 3})
			if err != nil {
				t.Fatal(err)
			}
			if packet == nil {
				t.Fatal("expected negotiation packet")
			}
			if packet.Kind != StreamNegotiationResponse {
				t.Errorf("kind = %v, want negotiation response", packet.Kind)
			}
			if packet.NegotiationResponse != response {
				t.Errorf("response = %q, want %q", packet.NegotiationResponse, response)
			}
			if !bytes.Equal(packet.Raw, []byte{response}) {
				t.Errorf("unexpected raw response: %v", packet.Raw)
			}

			// Only the negotiation byte should have been consumed.
			if !bytes.Equal(parser.buffer, []byte{1, 2, 3}) {
				t.Errorf("unexpected remaining buffer: %v", parser.buffer)
			}
		})
	}
}

func TestNegotiationModeRejectsInvalidResponse(t *testing.T) {
	parser := NewStreamParser(BackendToFrontend, FramingNegotiation)

	_, err := parser.Feed([]byte{'X'})
	if err == nil {
		t.Fatal("expected invalid negotiation error")
	}
}

func TestNegotiationModeHandlesFragmentedResponse(t *testing.T) {
	parser := NewStreamParser(BackendToFrontend, FramingNegotiation)

	packet, err := parser.Feed(nil)
	if err != nil || packet != nil {
		t.Fatalf("empty input: packet=%#v err=%v", packet, err)
	}

	packet, err = parser.Feed([]byte{'S'})
	if err != nil {
		t.Fatal(err)
	}
	if packet == nil || packet.NegotiationResponse != 'S' {
		t.Fatalf("unexpected negotiation packet: %#v", packet)
	}
}

func TestOpaqueModeReturnsAllBufferedBytes(t *testing.T) {
	parser := NewStreamParser(BackendToFrontend, FramingOpaque)

	first := []byte{1, 2, 3}
	packet, err := parser.Feed(first)
	if err != nil {
		t.Fatal(err)
	}
	if packet == nil || packet.Kind != StreamOpaqueBytes {
		t.Fatalf("unexpected packet: %#v", packet)
	}
	if !bytes.Equal(packet.Raw, first) {
		t.Errorf("raw = %v, want %v", packet.Raw, first)
	}
	if len(parser.buffer) != 0 {
		t.Errorf("buffer not cleared: %d bytes", len(parser.buffer))
	}

	packet, err = parser.Feed(nil)
	if err != nil {
		t.Fatal(err)
	}
	if packet != nil {
		t.Fatalf("expected no packet for empty buffer, got %#v", packet)
	}
}

func TestOpaqueModePreservesBytesAcrossFeeds(t *testing.T) {
	parser := NewStreamParser(BackendToFrontend, FramingOpaque)

	packet, err := parser.Feed([]byte{1, 2})
	if err != nil {
		t.Fatal(err)
	}
	if packet == nil || !bytes.Equal(packet.Raw, []byte{1, 2}) {
		t.Fatalf("unexpected first packet: %#v", packet)
	}

	packet, err = parser.Feed([]byte{3, 4})
	if err != nil {
		t.Fatal(err)
	}
	if packet == nil || !bytes.Equal(packet.Raw, []byte{3, 4}) {
		t.Fatalf("unexpected second packet: %#v", packet)
	}
}

func TestStreamParserRejectsUnknownMode(t *testing.T) {
	parser := NewStreamParser(FrontendToBackend, FramingMode(255))

	_, err := parser.Feed(nil)
	if err == nil {
		t.Fatal("expected unknown framing mode error")
	}
}

func TestDecodeReadyForQuery(t *testing.T) {
	tests := []byte{'I', 'T', 'E'}

	for _, status := range tests {
		t.Run(string(status), func(t *testing.T) {
			got, err := DecodeReadyForQuery([]byte{status})
			if err != nil {
				t.Fatal(err)
			}
			if got.TxStatus != status {
				t.Errorf("status = %q, want %q", got.TxStatus, status)
			}
		})
	}
}

func TestDecodeReadyForQueryRejectsInvalidPayloads(t *testing.T) {
	tests := []struct {
		name    string
		payload []byte
	}{
		{name: "empty", payload: nil},
		{name: "too long", payload: []byte{'I', 'T'}},
		{name: "invalid status", payload: []byte{'X'}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DecodeReadyForQuery(tc.payload)
			if err == nil {
				t.Fatal("expected decoding error")
			}
		})
	}
}

// Test helpers. These deliberately construct wire bytes independently
// of production encoders.

func testMessageFrame(messageType byte, payload []byte) []byte {
	length := uint32(4 + len(payload))
	wire := make([]byte, 1+int(length))
	wire[0] = messageType
	binary.BigEndian.PutUint32(wire[1:5], length)
	copy(wire[5:], payload)
	return wire
}

func testLengthHeader(messageType byte, length uint32) []byte {
	wire := make([]byte, 5)
	wire[0] = messageType
	binary.BigEndian.PutUint32(wire[1:5], length)
	return wire
}

func testStartupLengthHeader(length uint32) []byte {
	wire := make([]byte, 4)
	binary.BigEndian.PutUint32(wire, length)
	return wire
}

func testSpecialStartupFrame(code uint32) []byte {
	return testSpecialStartupFrameWithLength(code, 8)
}

func testSpecialStartupFrameWithLength(code uint32, length uint32) []byte {
	wire := make([]byte, length)
	binary.BigEndian.PutUint32(wire[:4], length)
	binary.BigEndian.PutUint32(wire[4:8], code)
	return wire
}

func testCancelRequestFrame(processID uint32, secretKey []byte) []byte {
	length := uint32(12 + len(secretKey))
	wire := make([]byte, length)

	binary.BigEndian.PutUint32(wire[:4], length)
	binary.BigEndian.PutUint32(wire[4:8], CancelRequestCode)
	binary.BigEndian.PutUint32(wire[8:12], processID)
	copy(wire[12:], secretKey)

	return wire
}

func testStartupFrame(protocolVersion uint32, parameters map[string]string) []byte {
	var body bytes.Buffer

	var version [4]byte
	binary.BigEndian.PutUint32(version[:], protocolVersion)
	body.Write(version[:])

	keys := make([]string, 0, len(parameters))
	for key := range parameters {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	for _, key := range keys {
		body.WriteString(key)
		body.WriteByte(0)
		body.WriteString(parameters[key])
		body.WriteByte(0)
	}
	body.WriteByte(0)

	length := uint32(4 + body.Len())
	wire := make([]byte, length)

	binary.BigEndian.PutUint32(wire[:4], length)
	copy(wire[4:], body.Bytes())

	return wire
}

func TestStreamParserPausedPreservesBufferedBytes(t *testing.T) {
	parser := NewStreamParser(
		FrontendToBackend,
		FramingPaused,
	)

	input := []byte{1, 2, 3, 4}

	packet, err := parser.Feed(input)
	if err != nil {
		t.Fatal(err)
	}
	if packet != nil {
		t.Fatalf("expected no packet while paused, got %#v", packet)
	}

	if !bytes.Equal(parser.buffer, input) {
		t.Fatalf("buffer = %v, want %v", parser.buffer, input)
	}

	parser.SetMode(FramingOpaque)

	packet, err = parser.Feed(nil)
	if err != nil {
		t.Fatal(err)
	}
	if packet == nil {
		t.Fatal("expected packet after resuming parser")
	}
	if packet.Kind != StreamOpaqueBytes {
		t.Fatalf("kind = %v, want StreamOpaqueBytes", packet.Kind)
	}
	if !bytes.Equal(packet.Raw, input) {
		t.Fatalf("raw = %v, want %v", packet.Raw, input)
	}
}
