package pool

import "fmt"

type backendState uint8

const (
	backendNew backendState = iota
	backendIdle
	backendInUse
	backendResetting
	backendUnhealthy
	backendClosed
)

func (s backendState) String() string {
	switch s {
	case backendNew:
		return "new"
	case backendIdle:
		return "idle"
	case backendInUse:
		return "in-use"
	case backendResetting:
		return "resetting"
	case backendUnhealthy:
		return "unhealthy"
	case backendClosed:
		return "closed"
	default:
		return fmt.Sprintf("unknown(%d)", s)
	}
}

// All transitions are performed while Manager.mu is held.
func transitionBackend(b *backend, next backendState) error {
	if b == nil {
		return fmt.Errorf("pool: nil backend")
	}
	if b.state == next {
		return nil
	}

	valid := false
	switch b.state {
	case backendNew:
		valid = next == backendInUse || next == backendUnhealthy || next == backendClosed
	case backendIdle:
		valid = next == backendInUse || next == backendUnhealthy || next == backendClosed
	case backendInUse:
		valid = next == backendResetting || next == backendUnhealthy || next == backendClosed
	case backendResetting:
		valid = next == backendIdle || next == backendUnhealthy || next == backendClosed
	case backendUnhealthy:
		valid = next == backendClosed
	}
	if !valid {
		return fmt.Errorf("pool: invalid backend transition %s -> %s", b.state, next)
	}
	b.state = next
	return nil
}
