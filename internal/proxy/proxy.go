
package proxy

import (
    "context"
    "errors"
    "io"
    "log"
    "net"
    "sync"
)

type Proxy struct {
    BackendAddr string
}

func New(backendAddr string) *Proxy {
    return &Proxy{
        BackendAddr: backendAddr,
    }
}

func (p *Proxy) Handle(ctx context.Context, client net.Conn) error {
    defer client.Close()

    dialer := net.Dialer{}
    backend, err := dialer.DialContext(
        ctx,
        "tcp",
        p.BackendAddr,
    )
    if err != nil {
        return err
    }
    defer backend.Close()

    log.Printf(
        "Proxy established: %s -> %s",
        client.RemoteAddr(),
        backend.RemoteAddr(),
    )

    stop := context.AfterFunc(ctx, func() {
        client.Close()
        backend.Close()
    })
    defer stop()

    var wg sync.WaitGroup
    wg.Add(2)

    errCh := make(chan error, 2)

    go func() {
        defer wg.Done()
        errCh <- forward(backend, client, "CLIENT -> BACKEND")
    }()

    go func() {
        defer wg.Done()
        errCh <- forward(client, backend, "BACKEND -> CLIENT")
    }()

    firstErr := <-errCh

    client.Close()
    backend.Close()

    wg.Wait()

    if ctx.Err() != nil {
        return ctx.Err()
    }

    if firstErr != nil && !errors.Is(firstErr, net.ErrClosed) {
        return firstErr
    }

    return nil
}

func forward(dst, src net.Conn, direction string) error {
    reader := io.TeeReader(src, inspectorWriter{
        direction: direction,
    })

    _, err := io.Copy(dst, reader)

    if err != nil && !errors.Is(err, net.ErrClosed) {
        log.Printf("%s forwarding error: %v", direction, err)
    }

    return err
}

type inspectorWriter struct {
    direction string
}

func (w inspectorWriter) Write(data []byte) (int, error) {
    log.Printf("%s: % x", w.direction, data)
    return len(data), nil
}
