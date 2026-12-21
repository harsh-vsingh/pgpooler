
package network

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"

	"github.com/harsh-vsingh/pgpooler/internal/protocol"
)

const bufferSize = 32 * 1024

func (c *Connection) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer c.Close()

	results := make(chan error, 2)

	go func() {
		results <- c.forward(
			c.client,
			c.backend,
			protocol.FrontendToBackend,
		)
	}()

	go func() {
		results <- c.forward(
			c.backend,
			c.client,
			protocol.BackendToFrontend,
		)
	}()

	var firstErr error
	completed := 0
	ctxDone := ctx.Done()

	for completed < 2 {
		select {
		case err := <-results:
			completed++

			// Error in either direction terminates the connection.
			if err != nil && firstErr == nil {
				firstErr = err
				cancel()
				_ = c.Close()
			}

		case <-ctxDone:
			if firstErr == nil {
				firstErr = ctx.Err()
			}

			_ = c.Close()

			// Disable this select case so we can wait for
			// both forwarding goroutines without spinning.
			ctxDone = nil
		}
	}

	return firstErr
}

func (c *Connection) forward(
	src net.Conn,
	dst net.Conn,
	direction protocol.Direction,
) error {
	buf := make([]byte, bufferSize)

	for {
		n, readErr := src.Read(buf)

		if n > 0 {
			data := buf[:n]

			if c.protocol.State() != protocol.StateClosing {
				_, err := c.protocol.Feed(direction, data)

				if err != nil &&
					c.protocol.State() != protocol.StateClosing {
					return fmt.Errorf(
						"protocol inspection (%s): %w",
						direction,
						err,
					)
				}
			}

			if err := writeAll(dst, data); err != nil {
				return fmt.Errorf("forward (%s): %w", direction, err)
			}
		}

		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return closeWrite(dst)
			}

			return fmt.Errorf("read (%s): %w", direction, readErr)
		}
	}
}

func writeAll(dst net.Conn, data []byte) error {
	for len(data) > 0 {
		n, err := dst.Write(data)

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

// Performs a TCP half close when the connection supports it.
func closeWrite(conn net.Conn) error {
	if cw, ok := conn.(interface {
		CloseWrite() error
	}); ok {
		return cw.CloseWrite()
	}

	return nil
}
