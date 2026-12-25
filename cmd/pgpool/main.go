package main

import (
	"context"
	"time"
	"log"
	"net"
	"os"
	"os/signal"
	"errors"
	"sync"
	"syscall"

	"github.com/harsh-vsingh/pgpooler/internal/network"
	"github.com/harsh-vsingh/pgpooler/internal/pool"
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

	cfg := pool.Config{
		MaxOpen:      20,
		MaxIdle:      10,
		MaxLifetime:  30 * time.Minute,
		IdleTimeout:  5 * time.Minute,
		ResetTimeout: 5 * time.Second,
	}

	factory := pool.FactoryFunc(func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", backendAddr)
	})

	manager, err := pool.NewManager(cfg, factory, pool.PostgresResetter{})
	if err != nil {
		log.Fatal(err)
	}

	listener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		manager.Close()
		log.Fatal(err)
	}

	stopListener := context.AfterFunc(ctx, func() {
		listener.Close()
	})

	log.Printf("Proxy listening on %s", listenAddr)

	var wg sync.WaitGroup
	p, err := network.NewProxy(manager)
	if err != nil {
		manager.Close()
		log.Fatal(err)
	}

	for {
		client, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			log.Printf("accept error: %v", err)
			continue
		}

		wg.Add(1)
		go func(client net.Conn) {
			defer wg.Done()

			if err := p.Handle(ctx, client); err != nil {
				log.Printf("connection error: %v", err)
			}
		}(client)
	}

	stopListener()
	log.Println("Stopping listener; waiting for active connections")

	wg.Wait()

	if err := manager.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		log.Printf("pool shutdown error: %v", err)
	}

	log.Println("Proxy shutdown complete")
}