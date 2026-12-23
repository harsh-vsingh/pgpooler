package pool

import "fmt"

func transitionBackend(
	backend *Backend,
	next BackendState,
) error {
	if backend == nil {
		return fmt.Errorf("pool: nil backend")
	}

	for {
		current := backend.State()

		valid := false

		switch current {
		case BackendNew:
			valid = next == BackendIdle ||
				next == BackendUnhealthy ||
				next == BackendClosed

		case BackendIdle:
			valid = next == BackendInUse ||
				next == BackendUnhealthy ||
				next == BackendClosed

		case BackendInUse:
			valid = next == BackendIdle ||
				next == BackendUnhealthy ||
				next == BackendClosed

		case BackendUnhealthy:
			valid = next == BackendClosed
		}

		if !valid {
			return fmt.Errorf(
				"pool: invalid backend transition %d -> %d",
				current,
				next,
			)
		}

		if backend.state.CompareAndSwap(
			uint32(current),
			uint32(next),
		) {
			return nil
		}
	}
}
