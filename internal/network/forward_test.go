package network

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/harsh-vsingh/pgpooler/internal/protocol"
)

func TestForwardInspectsAndForwardsStartupMessage(t *testing.T) {
	source, sourcePeer := net.Pipe()
	defer source.Close()
	defer sourcePeer.Close()
	destination, destinationPeer := net.Pipe()
	defer destination.Close()
	defer destinationPeer.Close()

	conn := &Connection{protocol: protocol.NewProtocolConnection()}
	startup := startupPacket()

	forwardResult := make(chan error, 1)
	go func() {
		forwardResult <- conn.forward(context.Background(), source, destination, protocol.FrontendToBackend)
	}()

	writeResult := make(chan error, 1)
	go func() {
		_, err := sourcePeer.Write(startup)
		if closeErr := sourcePeer.Close(); err == nil {
			err = closeErr
		}
		writeResult <- err
	}()

	_ = destinationPeer.SetReadDeadline(time.Now().Add(time.Second))
	got := make([]byte, len(startup))
	if _, err := io.ReadFull(destinationPeer, got); err != nil {
		t.Fatalf("read forwarded startup packet: %v", err)
	}
	if string(got) != string(startup) {
		t.Fatal("forwarded startup packet differs from input")
	}
	if err := <-writeResult; err != nil {
		t.Fatal(err)
	}
	if err := <-forwardResult; err != nil {
		t.Fatalf("forward returned error for valid startup packet: %v", err)
	}
}

func startupPacket() []byte {
	payload := make([]byte, 4)
	binary.BigEndian.PutUint32(payload, 196608) // PostgreSQL protocol 3.0.
	payload = append(payload, []byte("user\x00test\x00database\x00test\x00\x00")...)

	packet := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(packet, uint32(len(packet)))
	copy(packet[4:], payload)
	return packet
}
