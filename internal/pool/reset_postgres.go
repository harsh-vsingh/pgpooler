package pool

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"
)

const maxResetMessageLength = 64 << 20

// PostgresResetter resets a PostgreSQL connection using ROLLBACK followed by
// DISCARD ALL. It works with net.Conn and tls.Conn. The connection must not be
// used concurrently while Reset is running.
type PostgresResetter struct{}

func (PostgresResetter) Reset(ctx context.Context, conn net.Conn) error {
	if ctx == nil {
		return errors.New("pool: nil reset context")
	}
	if conn == nil {
		return errors.New("pool: nil connection")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// A context deadline is not automatically applied to net.Conn I/O.
	// Install a deadline and interrupt I/O if the context is cancelled.
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return fmt.Errorf("set reset deadline: %w", err)
		}
	}
	cancelDone := make(chan struct{})
	stopCancel := context.AfterFunc(ctx, func() {
		_ = conn.SetDeadline(time.Now())
		close(cancelDone)
	})
	defer func() {
		if !stopCancel() {
			<-cancelDone
		}
		_ = conn.SetDeadline(time.Time{})
	}()

	if err := runResetQuery(ctx, conn, "ROLLBACK"); err != nil {
		return err
	}
	if err := runResetQuery(ctx, conn, "DISCARD ALL"); err != nil {
		return err
	}
	return nil
}

func runResetQuery(ctx context.Context, conn net.Conn, query string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	body := append([]byte(query), 0)
	packet := make([]byte, 1+4+len(body))
	packet[0] = 'Q'
	binary.BigEndian.PutUint32(packet[1:5], uint32(4+len(body)))
	copy(packet[5:], body)
	if err := writeFull(conn, packet); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("write %s: %w", query, err)
	}

	commandCompleteSeen := false
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var header [5]byte
		if _, err := io.ReadFull(conn, header[:]); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("read %s response header: %w", query, err)
		}
		length := binary.BigEndian.Uint32(header[1:])
		if length < 4 || length > maxResetMessageLength {
			return fmt.Errorf("invalid PostgreSQL response length %d", length)
		}
		payload := make([]byte, int(length-4))
		if _, err := io.ReadFull(conn, payload); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("read %s response body: %w", query, err)
		}

		switch header[0] {
		case 'C': // CommandComplete
			if commandCompleteSeen {
				return fmt.Errorf("duplicate CommandComplete while resetting after %s", query)
			}
			tag, ok := commandTag(payload)
			if !ok || tag != query {
				return fmt.Errorf("unexpected CommandComplete tag %q while resetting after %s", tag, query)
			}
			commandCompleteSeen = true
		case 'N', 'S', 'A':
			// NoticeResponse, ParameterStatus and NotificationResponse are benign.
		case 'E':
			return fmt.Errorf("PostgreSQL rejected %s: %s", query, postgresErrorMessage(payload))
		case 'Z':
			if len(payload) != 1 {
				return fmt.Errorf("invalid ReadyForQuery payload length %d", len(payload))
			}
			if !commandCompleteSeen {
				return fmt.Errorf("ReadyForQuery received before CommandComplete for %s", query)
			}
			if payload[0] != 'I' {
				return fmt.Errorf("backend not idle after %s: transaction status %q", query, payload[0])
			}
			return nil
		default:
			return fmt.Errorf("unexpected PostgreSQL message %q while resetting after %s", header[0], query)
		}
	}
}

func commandTag(payload []byte) (string, bool) {
	if len(payload) < 2 || payload[len(payload)-1] != 0 {
		return "", false
	}
	for i := 0; i < len(payload)-1; i++ {
		if payload[i] == 0 {
			return "", false
		}
	}
	return string(payload[:len(payload)-1]), true
}

func postgresErrorMessage(payload []byte) string {
	var message string
	for i := 0; i < len(payload); {
		field := payload[i]
		i++
		if field == 0 {
			break
		}
		end := i
		for end < len(payload) && payload[end] != 0 {
			end++
		}
		if end == len(payload) {
			break
		}
		value := string(payload[i:end])
		if field == 'M' {
			message = value
		}
		i = end + 1
	}
	if message == "" {
		return strings.TrimSpace(string(payload))
	}
	return message
}

func writeFull(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}
