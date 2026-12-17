
package main

import (
	"context"
	"errors"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"bytes"
)

func handleConnection(ctx context.Context, client net.Conn) {
	defer client.Close()

	backend, err := net.Dial("tcp", "localhost:5432")
	if err != nil {
		log.Printf("Backend connection failed: %v", err)
		return
	}
	defer backend.Close()

	log.Printf(
		"Client %s connected to PostgreSQL",
		client.RemoteAddr(),
	)

	var wg sync.WaitGroup
	wg.Add(2)

	var clientToBackend bytes.Buffer
	var backendToClient bytes.Buffer

	go func() {
		defer wg.Done()

		reader := io.TeeReader(client, &clientToBackend)

		_, err := io.Copy(backend, reader)
		if err != nil && !errors.Is(err, net.ErrClosed) {
			log.Printf("Client-to-backend error:\n% x", clientToBackend.Bytes())
		}

		log.Printf("Client sent:\n% x", clientToBackend.Bytes())
	}()

	go func() {
		defer wg.Done()

		reader := io.TeeReader(backend, &backendToClient)

		_, err := io.Copy(client, reader)
		if err != nil && !errors.Is(err, net.ErrClosed) {
			log.Printf("Backend-to-client error:\n% x", backendToClient.Bytes())
		}

		log.Printf("Backend sent:\n% x", backendToClient.Bytes())
	}()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-ctx.Done():
	case <-done:
	}

	client.Close()
	backend.Close()

	wg.Wait()

	log.Printf("Client %s disconnected", client.RemoteAddr())
}

func main() {
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	listener, err := net.Listen("tcp", ":9000")
	if err != nil {
		log.Fatal(err)
	}
	defer listener.Close()

	stopListener := context.AfterFunc(ctx, func() {
		listener.Close()
	})
	defer stopListener()

	log.Println("PostgreSQL proxy listening on :9000")

	var wg sync.WaitGroup

	for {
		client, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			log.Printf("Accept error: %v", err)
			continue
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			handleConnection(ctx, client)
		}()
	}

	log.Println("Stopping new connections")
	wg.Wait()
	log.Println("Proxy shutdown complete")
}
