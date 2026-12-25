package network

import (
	"net"
	"sync"

	"github.com/harsh-vsingh/pgpooler/internal/pool"
	"github.com/harsh-vsingh/pgpooler/internal/protocol"
)

// Connection owns the client socket and one backend lease. It never closes a
// reusable backend directly; the lease decides whether it is released/discarded.
type Connection struct {
	client   net.Conn
	lease    *pool.Lease
	protocol *protocol.ProtocolConnection

	clientCloseOnce sync.Once
}

func NewConnection(client net.Conn, lease *pool.Lease) *Connection {
	return &Connection{
		client:   client,
		lease:    lease,
		protocol: protocol.NewProtocolConnection(),
	}
}

func (c *Connection) Snapshot() protocol.ProtocolSnapshot {
	return c.protocol.Snapshot()
}

func (c *Connection) closeClient() error {
	var err error
	c.clientCloseOnce.Do(func() { err = c.client.Close() })
	return err
}
