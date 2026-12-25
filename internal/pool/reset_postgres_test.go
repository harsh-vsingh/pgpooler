package pool

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

func TestPostgresResetter(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	serverErr := make(chan error, 1)
	go func() {
		for _, expectedQuery := range []string{"ROLLBACK", "DISCARD ALL"} {
			query, err := readSimpleQuery(server)
			if err != nil {
				serverErr <- err
				return
			}
			if query != expectedQuery {
				serverErr <- errors.New("unexpected query: " + query)
				return
			}
			if err := writeBackendMessage(server, 'C', append([]byte(expectedQuery), 0)); err != nil {
				serverErr <- err
				return
			}
			if err := writeBackendMessage(server, 'Z', []byte{'I'}); err != nil {
				serverErr <- err
				return
			}
		}
		serverErr <- nil
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := (PostgresResetter{}).Reset(ctx, client); err != nil {
		t.Fatal(err)
	}
	if err := <-serverErr; err != nil {
		t.Fatal(err)
	}
}

func TestPostgresResetterRejectsReadyBeforeCommandComplete(t *testing.T) {
	assertResetResponseError(t, func(conn net.Conn) error {
		return writeBackendMessage(conn, 'Z', []byte{'I'})
	}, "before CommandComplete")
}

func TestPostgresResetterRejectsWrongCommandTag(t *testing.T) {
	assertResetResponseError(t, func(conn net.Conn) error {
		return writeBackendMessage(conn, 'C', []byte("SELECT 1\x00"))
	}, "unexpected CommandComplete tag")
}

func TestPostgresResetterRejectsErrorResponse(t *testing.T) {
	assertResetResponseError(t, func(conn net.Conn) error {
		payload := []byte{'S'}
		payload = append(payload, "ERROR\x00"...)
		payload = append(payload, 'M')
		payload = append(payload, "permission denied\x00"...)
		payload = append(payload, 0)
		return writeBackendMessage(conn, 'E', payload)
	}, "permission denied")
}

func TestPostgresResetterRejectsMalformedFrame(t *testing.T) {
	assertResetResponseError(t, func(conn net.Conn) error {
		var frame [5]byte
		frame[0] = 'Z'
		binary.BigEndian.PutUint32(frame[1:], 3) // PostgreSQL length must be >= 4.
		_, err := conn.Write(frame[:])
		return err
	}, "invalid PostgreSQL response length")
}

func TestPostgresResetterRejectsUnexpectedMessage(t *testing.T) {
	assertResetResponseError(t, func(conn net.Conn) error {
		return writeBackendMessage(conn, 'D', []byte("unexpected"))
	}, "unexpected PostgreSQL message")
}

func TestPostgresResetterCancellation(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	serverRead := make(chan error, 1)
	go func() {
		_, err := readSimpleQuery(server)
		serverRead <- err
	}()

	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- (PostgresResetter{}).Reset(ctx, client) }()
	if err := <-serverRead; err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Reset did not stop after context cancellation")
	}
}

func assertResetResponseError(t *testing.T, respond func(net.Conn) error, want string) {
	t.Helper()
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	serverErr := make(chan error, 1)
	go func() {
		if _, err := readSimpleQuery(server); err != nil {
			serverErr <- err
			return
		}
		serverErr <- respond(server)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := (PostgresResetter{}).Reset(ctx, client)
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("got %v, want error containing %q", err, want)
	}
	if serverErr := <-serverErr; serverErr != nil {
		t.Fatal(serverErr)
	}
}

func readSimpleQuery(conn net.Conn) (string, error) {
	var header [5]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return "", err
	}
	if header[0] != 'Q' {
		return "", errors.New("unexpected frontend message type")
	}
	length := binary.BigEndian.Uint32(header[1:])
	if length < 5 {
		return "", errors.New("invalid query length")
	}
	body := make([]byte, int(length-4))
	if _, err := io.ReadFull(conn, body); err != nil {
		return "", err
	}
	if body[len(body)-1] != 0 {
		return "", errors.New("query is not null terminated")
	}
	return string(body[:len(body)-1]), nil
}

func writeBackendMessage(conn net.Conn, typ byte, payload []byte) error {
	frame := make([]byte, 5+len(payload))
	frame[0] = typ
	binary.BigEndian.PutUint32(frame[1:5], uint32(4+len(payload)))
	copy(frame[5:], payload)
	_, err := conn.Write(frame)
	return err
}
