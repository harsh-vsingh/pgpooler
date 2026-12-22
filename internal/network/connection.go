package network

import (
	"net"
	"sync"

	"github.com/harsh-vsingh/pgpooler/internal/protocol"
)

type Connection struct {
	client   net.Conn
	backend  net.Conn
	protocol *protocol.ProtocolConnection

	closeOnce sync.Once
	closeErr  error
}

func NewConnection(client, backend net.Conn) *Connection {
	return &Connection{
		client:   client,
		backend:  backend,
		protocol: protocol.NewProtocolConnection(),
	}
}

func (c *Connection) Close() error {
	c.closeOnce.Do(func() {
		err1 := c.client.Close()
		err2 := c.backend.Close()

		if err1 != nil {
			c.closeErr = err1
		} else {
			c.closeErr = err2
		}
	})

	return c.closeErr
}
