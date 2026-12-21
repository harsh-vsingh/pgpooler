
package network

import (
	"context"
	"fmt"
	"net"
)

type Proxy struct {
	backendAddr string
	dialer      net.Dialer
}

func NewProxy(backendAddr string) *Proxy {
	return &Proxy{
		backendAddr: backendAddr,
		dialer:      net.Dialer{},
	}
}

func (p *Proxy) Handle(ctx context.Context, client net.Conn) error {
	backend, err := p.dialer.DialContext(
		ctx,
		"tcp",
		p.backendAddr,
	)
	if err != nil {
		_ = client.Close()
		return fmt.Errorf("connect to backend: %w", err)
	}

	conn := NewConnection(client, backend)
	return conn.Run(ctx)
}
