package pool

import (
	"errors"
	"fmt"
	"time"
)

var ErrInvalidConfig = errors.New("pool: invalid configuration")

type Config struct {
	// MaxOpen includes both established backends and in-progress opens.
	MaxOpen int
	// MaxIdle is the maximum number of established idle backends retained.
	MaxIdle int

	MaxLifetime  time.Duration
	IdleTimeout  time.Duration
	ResetTimeout time.Duration
}

func (c Config) validate() error {
	if c.MaxOpen <= 0 {
		return fmt.Errorf("%w: MaxOpen must be greater than zero", ErrInvalidConfig)
	}
	if c.MaxIdle < 0 || c.MaxIdle > c.MaxOpen {
		return fmt.Errorf("%w: MaxIdle must be between zero and MaxOpen", ErrInvalidConfig)
	}
	if c.MaxLifetime < 0 || c.IdleTimeout < 0 || c.ResetTimeout < 0 {
		return fmt.Errorf("%w: durations cannot be negative", ErrInvalidConfig)
	}
	return nil
}
