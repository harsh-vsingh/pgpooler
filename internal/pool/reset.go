package pool

import (
	"context"
	"errors"
	"net"
)

var (
	ErrResetterRequired = errors.New("pool: resetter is required")
	ErrResetFailed      = errors.New("pool: backend reset failed")
)

type Resetter interface {
	Reset(ctx context.Context, conn net.Conn) error
}

type ResetterFunc func(context.Context, net.Conn) error

func (f ResetterFunc) Reset(ctx context.Context, conn net.Conn) error {
	if f == nil {
		return ErrResetterRequired
	}
	return f(ctx, conn)
}
