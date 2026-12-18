
package main

import (
    "context"
    "errors"
    "log"
    "net"
    "os"
    "os/signal"
    "sync"
    "syscall"

    "github.com/harsh-vsingh/pgpooler/internal/proxy"
)

const (
    listenAddr  = ":9000"
    backendAddr = "localhost:5432"
)

func main() {
    ctx, stop := signal.NotifyContext(
        context.Background(),
        os.Interrupt,
        syscall.SIGTERM,
    )
    defer stop()

    p := proxy.New(backendAddr)

    listener, err := net.Listen("tcp", listenAddr)
    if err != nil {
        log.Fatal(err)
    }
    defer listener.Close()

    stopListener := context.AfterFunc(ctx, func() {
        listener.Close()
    })
    defer stopListener()

    log.Printf("Proxy listening on %s", listenAddr)

    var wg sync.WaitGroup

    for {
        client, err := listener.Accept()
        if err != nil {
            if ctx.Err() != nil {
                break
            }

            if errors.Is(err, net.ErrClosed) {
                break
            }

            log.Printf("Accept error: %v", err)
            continue
        }

        wg.Add(1)

        go func() {
            defer wg.Done()

            if err := p.Handle(ctx, client); err != nil &&
                !errors.Is(err, context.Canceled) &&
                !errors.Is(err, net.ErrClosed) {
                log.Printf("Connection error: %v", err)
            }
        }()
    }

    log.Println("Stopping listener; waiting for active connections")
    wg.Wait()

    log.Println("Proxy shutdown complete")
}
