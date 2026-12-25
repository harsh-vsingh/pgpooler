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
	if ctx == nil {
		_ = c.lease.Discard()
		_ = c.closeClient()
		return errors.New("network: nil context")
	}
	backend := c.lease.Conn()
	if backend == nil {
		_ = c.closeClient()
		return errors.New("network: backend lease is not active")
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	results := make(chan error, 2)
	go func() {
		results <- c.forward(runCtx, c.client, backend, protocol.FrontendToBackend)
	}()
	go func() {
		results <- c.forward(runCtx, backend, c.client, protocol.BackendToFrontend)
	}()

	var firstErr error
	completed := 0
	ctxDone := runCtx.Done()
	for completed < 2 {
		select {
		case err := <-results:
			completed++
			if err != nil && firstErr == nil {
				firstErr = err
				// Discard closes the backend and interrupts the other reader.
				_ = c.lease.Discard()
				_ = c.closeClient()
				cancel()
			}
		case <-ctxDone:
			if firstErr == nil {
				firstErr = runCtx.Err()
			}
			_ = c.lease.Discard()
			_ = c.closeClient()
			cancel()
			ctxDone = nil
		}
	}

	_ = c.closeClient()
	if firstErr != nil {
		// Discard is idempotent at the manager level; Lease enforces exactly once.
		return firstErr
	}
	return nil
}

func (c *Connection) forward(
	ctx context.Context,
	src net.Conn,
	dst net.Conn,
	direction protocol.Direction,
) error {
	buf := make([]byte, bufferSize)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, readErr := src.Read(buf)
		if n > 0 {
			data := buf[:n]
			if c.protocol.State() != protocol.StateClosing {
				if _, err := c.protocol.Feed(direction, data); err != nil {
					return fmt.Errorf("protocol inspection (%s): %w", direction, err)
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

func closeWrite(conn net.Conn) error {
	if cw, ok := conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}
