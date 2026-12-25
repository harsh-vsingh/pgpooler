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

	"github.com/harsh-vsingh/pgpooler/internal/pool"
	"github.com/harsh-vsingh/pgpooler/internal/protocol"
)

// Creates a pool manager with one backend connection.
// The manager owns backend after successful registration/acquisition.
func newTestLease(
	t *testing.T,
	backend net.Conn,
) (*pool.Lease, *pool.Manager) {
	t.Helper()

	manager, err := pool.NewManager(
		pool.Config{
			MaxOpen: 1,
			MaxIdle: 1,
		},
		pool.FactoryFunc(func(ctx context.Context) (net.Conn, error) {
			return backend, nil
		}),
		pool.ResetterFunc(func(ctx context.Context, conn net.Conn) error {
			return nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		_ = manager.Close()
	})

	lease, err := manager.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	return lease, manager
}

// --- Forwarding tests ---

func TestForwardCopiesStartupBytes(t *testing.T) {
	src, srcPeer := net.Pipe()
	backend, backendPeer := net.Pipe()

	defer src.Close()
	defer srcPeer.Close()
	defer backendPeer.Close()

	lease, _ := newTestLease(t, backend)
	defer lease.Discard()

	conn := NewConnection(src, lease)

	// PostgreSQL SSLRequest packet.
	wire := make([]byte, 8)
	binary.BigEndian.PutUint32(wire[:4], 8)
	binary.BigEndian.PutUint32(wire[4:], protocol.SSLRequestCode)

	result := make(chan error, 1)

	go func() {
		result <- conn.forward(
			context.Background(),
			src,
			backend,
			protocol.FrontendToBackend,
		)
	}()

	writeResult := make(chan error, 1)

	go func() {
		_, err := srcPeer.Write(wire)
		writeResult <- err
	}()

	got := make([]byte, len(wire))
	if _, err := io.ReadFull(backendPeer, got); err != nil {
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

	lease, _ := newTestLease(t, backend)

	conn := NewConnection(client, lease)

	ctx, cancel := context.WithCancel(context.Background())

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

	if lease.Conn() != nil {
		t.Fatal("lease should be finished after cancellation")
	}
}

func TestConnectionRunClosesClient(t *testing.T) {
	client, clientPeer := net.Pipe()
	backend, backendPeer := net.Pipe()

	defer clientPeer.Close()
	defer backendPeer.Close()

	lease, _ := newTestLease(t, backend)

	conn := NewConnection(client, lease)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_ = conn.Run(ctx)

	_ = clientPeer.SetReadDeadline(time.Now().Add(time.Second))

	if _, err := clientPeer.Read(make([]byte, 1)); err == nil {
		t.Fatal("expected client connection to be closed")
	}
}

// --- Proxy tests ---

func TestProxyHandleBackendUnavailable(t *testing.T) {
	client, clientPeer := net.Pipe()
	defer clientPeer.Close()

	manager, err := pool.NewManager(
		pool.Config{
			MaxOpen: 1,
			MaxIdle: 1,
		},
		pool.FactoryFunc(func(ctx context.Context) (net.Conn, error) {
			return nil, errors.New("backend unavailable")
		}),
		pool.ResetterFunc(func(ctx context.Context, conn net.Conn) error {
			return nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()

	proxy, err := NewProxy(manager)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		2*time.Second,
	)
	defer cancel()

	err = proxy.Handle(ctx, client)
	if err == nil {
		t.Fatal("expected backend acquisition error")
	}

	// Handle should close the client when acquisition fails.
	_ = clientPeer.SetReadDeadline(time.Now().Add(time.Second))

	if _, readErr := clientPeer.Read(make([]byte, 1)); readErr == nil {
		t.Fatal("expected client connection to be closed")
	}
}
