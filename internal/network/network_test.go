package network

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/harsh-vsingh/pgpooler/internal/protocol"
)

// --- Forwarding tests ---

func TestForwardCopiesStartupBytes(t *testing.T) {
	src, srcPeer := net.Pipe()
	dst, dstPeer := net.Pipe()

	defer src.Close()
	defer srcPeer.Close()
	defer dst.Close()
	defer dstPeer.Close()

	conn := NewConnection(src, dst)

	// PostgreSQL SSLRequest packet.
	wire := make([]byte, 8)
	binary.BigEndian.PutUint32(wire[:4], 8)
	binary.BigEndian.PutUint32(wire[4:], protocol.SSLRequestCode)

	result := make(chan error, 1)

	go func() {
		result <- conn.forward(src, dst, protocol.FrontendToBackend)
	}()

	writeResult := make(chan error, 1)
	go func() {
		_, err := srcPeer.Write(wire)
		writeResult <- err
	}()

	got := make([]byte, len(wire))
	if _, err := io.ReadFull(dstPeer, got); err != nil {
		t.Fatalf("reading forwarded bytes: %v", err)
	}

	if err := <-writeResult; err != nil {
		t.Fatalf("writing source bytes: %v", err)
	}

	if !bytes.Equal(got, wire) {
		t.Fatalf("forwarded bytes = %v, want %v", got, wire)
	}

	// EOF should cause forward to return successfully.
	_ = srcPeer.Close()

	if err := <-result; err != nil {
		t.Fatalf("forward returned error: %v", err)
	}
}

func TestWriteAll(t *testing.T) {
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()

	want := []byte("PostgreSQL wire protocol")

	writeResult := make(chan error, 1)

	go func() {
		writeResult <- writeAll(left, want)
	}()

	got := make([]byte, len(want))
	if _, err := io.ReadFull(right, got); err != nil {
		t.Fatalf("reading bytes: %v", err)
	}

	if err := <-writeResult; err != nil {
		t.Fatalf("writeAll returned error: %v", err)
	}

	if !bytes.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

// --- Connection lifecycle tests ---

func TestConnectionRunCancellation(t *testing.T) {
	client, clientPeer := net.Pipe()
	backend, backendPeer := net.Pipe()

	defer clientPeer.Close()
	defer backendPeer.Close()

	conn := NewConnection(client, backend)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	result := make(chan error, 1)

	go func() {
		result <- conn.Run(ctx)
	}()

	cancel()

	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want context.Canceled", err)
		}

	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancellation")
	}
}

func TestConnectionClose(t *testing.T) {
	client, clientPeer := net.Pipe()
	backend, backendPeer := net.Pipe()

	defer clientPeer.Close()
	defer backendPeer.Close()

	conn := NewConnection(client, backend)

	if err := conn.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}

	// Close should be safe to call repeatedly.
	if err := conn.Close(); err != nil {
		t.Fatalf("second Close returned error: %v", err)
	}

	if _, err := client.Write([]byte("test")); err == nil {
		t.Fatal("expected client connection to be closed")
	}

	if _, err := backend.Write([]byte("test")); err == nil {
		t.Fatal("expected backend connection to be closed")
	}
}

// --- Proxy tests ---

func TestProxyHandleBackendUnavailable(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	addr := listener.Addr().String()

	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}

	client, clientPeer := net.Pipe()
	defer clientPeer.Close()

	proxy := NewProxy(addr)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		2*time.Second,
	)
	defer cancel()

	err = proxy.Handle(ctx, client)
	if err == nil {
		t.Fatal("expected backend connection error")
	}

	// Handle should close the client if backend dialing fails.
	_ = clientPeer.SetReadDeadline(time.Now().Add(time.Second))

	if _, readErr := clientPeer.Read(make([]byte, 1)); readErr == nil {
		t.Fatal("expected client connection to be closed")
	}
}

func makeTCPPair(t *testing.T) (*net.TCPConn, *net.TCPConn) {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	clientConn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}

	serverConn, err := listener.Accept()
	if err != nil {
		clientConn.Close()
		t.Fatal(err)
	}

	clientTCP, ok := clientConn.(*net.TCPConn)
	if !ok {
		t.Fatal("client connection is not TCP")
	}

	serverTCP, ok := serverConn.(*net.TCPConn)
	if !ok {
		t.Fatal("server connection is not TCP")
	}

	return clientTCP, serverTCP
}

func makeSSLRequest() []byte {
	wire := make([]byte, 8)
	binary.BigEndian.PutUint32(wire[:4], 8)
	binary.BigEndian.PutUint32(wire[4:], protocol.SSLRequestCode)
	return wire
}

func TestConnectionRunHalfClose(t *testing.T) {
	clientProxy, clientApp := makeTCPPair(t)
	backendProxy, backendApp := makeTCPPair(t)

	defer clientApp.Close()
	defer backendApp.Close()

	conn := NewConnection(clientProxy, backendProxy)

	result := make(chan error, 1)
	go func() {
		result <- conn.Run(context.Background())
	}()

	// Client sends data and half-closes its write direction.
	request := makeSSLRequest()

	if _, err := clientApp.Write(request); err != nil {
		t.Fatal(err)
	}

	if err := clientApp.CloseWrite(); err != nil {
		t.Fatal(err)
	}

	// Backend receives the request.
	gotRequest := make([]byte, len(request))
	if _, err := io.ReadFull(backendApp, gotRequest); err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(gotRequest, request) {
		t.Fatalf("request = %v, want %v", gotRequest, request)
	}

	// Backend must observe EOF but remain able to send a response.
	var oneByte [1]byte
	if _, err := backendApp.Read(oneByte[:]); !errors.Is(err, io.EOF) {
		t.Fatalf("backend read error = %v, want EOF", err)
	}

	response := []byte{'S'}
	if _, err := backendApp.Write(response); err != nil {
		t.Fatal(err)
	}

	if err := backendApp.CloseWrite(); err != nil {
		t.Fatal(err)
	}

	gotResponse := make([]byte, len(response))
	if _, err := io.ReadFull(clientApp, gotResponse); err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(gotResponse, response) {
		t.Fatalf("response = %v, want %v", gotResponse, response)
	}

	if _, err := clientApp.Read(oneByte[:]); !errors.Is(err, io.EOF) {
		t.Fatalf("client read error = %v, want EOF", err)
	}

	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("Run returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after both directions closed")
	}
}

func TestForwardReturnsProtocolError(t *testing.T) {
	src, srcPeer := net.Pipe()
	dst, dstPeer := net.Pipe()

	defer src.Close()
	defer srcPeer.Close()
	defer dst.Close()
	defer dstPeer.Close()

	conn := NewConnection(src, dst)

	result := make(chan error, 1)
	go func() {
		result <- conn.forward(
			src,
			dst,
			protocol.FrontendToBackend,
		)
	}()

	// Invalid PostgreSQL startup packet length.
	invalidPacket := make([]byte, 4)
	binary.BigEndian.PutUint32(invalidPacket, 4)

	writeResult := make(chan error, 1)
	go func() {
		_, err := srcPeer.Write(invalidPacket)
		writeResult <- err
	}()

	select {
	case err := <-result:
		if err == nil {
			t.Fatal("expected protocol inspection error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("forward did not return after invalid packet")
	}

	if err := <-writeResult; err != nil {
		t.Fatalf("writing invalid packet: %v", err)
	}
}

func TestStreamParserHandlesMultipleMessages(t *testing.T) {
	parser := protocol.NewStreamParser(
		protocol.BackendToFrontend,
		protocol.FramingRegular,
	)

	// Two valid empty regular messages.
	first := []byte{'Z', 0, 0, 0, 4}
	second := []byte{'Z', 0, 0, 0, 4}

	combined := append(first, second...)

	packet, err := parser.Feed(combined)
	if err != nil {
		t.Fatalf("Feed returned error: %v", err)
	}

	if packet == nil {
		t.Fatal("expected first packet")
	}

	if !bytes.Equal(packet.Raw, first) {
		t.Fatalf("first packet = %v, want %v", packet.Raw, first)
	}

	packet, err = parser.Feed(nil)
	if err != nil {
		t.Fatalf("Feed(nil) returned error: %v", err)
	}

	if packet == nil {
		t.Fatal("expected second packet")
	}

	if !bytes.Equal(packet.Raw, second) {
		t.Fatalf("second packet = %v, want %v", packet.Raw, second)
	}

	packet, err = parser.Feed(nil)
	if err != nil {
		t.Fatalf("final Feed(nil) returned error: %v", err)
	}

	if packet != nil {
		t.Fatal("expected no remaining packets")
	}
}
