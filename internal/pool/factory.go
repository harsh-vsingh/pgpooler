package pool

import (
	"context"
	"net"
)

// Factory opens a backend connection and must honor ctx.
//
// In the current transparent-proxy design, Open may return a raw TCP
// connection because the client's startup/authentication exchange is forwarded
// over it. A future reusable-pool factory must return a backend connection
// that is already authenticated and ready for normal frontend messages.
type Factory interface {
	Open(ctx context.Context) (net.Conn, error)
}

type FactoryFunc func(context.Context) (net.Conn, error)

func (f FactoryFunc) Open(ctx context.Context) (net.Conn, error) {
	if f == nil {
		return nil, ErrNoFactory
	}
	return f(ctx)
}
