package pool

import (
	"net"
	"time"
)

type backend struct {
	id        uint64
	conn      net.Conn
	state     backendState // protected by Manager.mu
	createdAt time.Time
	lastUsed  time.Time
}

func newBackend(id uint64, conn net.Conn, now time.Time) *backend {
	return &backend{
		id:        id,
		conn:      conn,
		state:     backendNew,
		createdAt: now,
		lastUsed:  now,
	}
}

func (b *backend) lifetimeExpired(now time.Time, cfg Config) bool {
	return cfg.MaxLifetime > 0 && now.Sub(b.createdAt) >= cfg.MaxLifetime
}

// expired is used only for idle backends.
func (b *backend) expired(now time.Time, cfg Config) bool {
	if b.lifetimeExpired(now, cfg) {
		return true
	}
	return cfg.IdleTimeout > 0 && now.Sub(b.lastUsed) >= cfg.IdleTimeout
}
