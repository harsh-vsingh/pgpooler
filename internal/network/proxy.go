package network

import (
	"context"
	"fmt"
	"net"

	"github.com/harsh-vsingh/pgpooler/internal/pool"
)

type Proxy struct {
	pool *pool.Manager
}

func NewProxy(manager *pool.Manager) (*Proxy, error) {
	if manager == nil {
		return nil, fmt.Errorf("network: nil pool manager")
	}
	return &Proxy{pool: manager}, nil
}

// Handle acquires one backend lease and runs the transparent protocol proxy.
// The backend is deliberately discarded after this client session: this
// version forwards the client's startup/authentication exchange to PostgreSQL,
// so the backend remains authenticated as that client and cannot safely be
// handed to another client yet. Reuse is enabled after frontend/backend auth
// separation is implemented in the session-pooling phase.
func (p *Proxy) Handle(ctx context.Context, client net.Conn) error {
	if client == nil {
		return fmt.Errorf("network: nil client connection")
	}
	defer client.Close()

	lease, err := p.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire backend: %w", err)
	}

	conn := NewConnection(client, lease)
	if err := conn.Run(ctx); err != nil {
		// Run discards the lease on forwarding, protocol or context errors.
		return err
	}

	if err := lease.Discard(); err != nil {
		return fmt.Errorf("discard session backend: %w", err)
	}
	return nil
}
