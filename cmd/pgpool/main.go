
package main

import (
    "context"
    "log"
    "net"
    "os"
    "os/signal"
    "sync"
    "syscall"

    "github.com/harsh-vsingh/pgpooler/internal/network"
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

    p := network.NewProxy(backendAddr)

    for {
        client, err := listener.Accept()
        if err != nil {
            break
        }

        go func(client net.Conn) {
            if err := p.Handle(ctx, client); err != nil {
                log.Printf("connection error: %v", err)
            }
        }(client)
    }

    log.Println("Stopping listener; waiting for active connections")
    wg.Wait()

    log.Println("Proxy shutdown complete")
}
