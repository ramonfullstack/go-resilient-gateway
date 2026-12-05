// Package retry runs an operation with capped exponential backoff and
// full jitter.
package retry

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"
)

// Policy describes how to retry. Rand and Sleep may be nil; they exist so
// tests can make timing deterministic.
type Policy struct {
	MaxAttempts int           // total attempts including the first (minimum 1)
	BaseDelay   time.Duration // ceiling for the first retry
	MaxDelay    time.Duration // ceiling for any retry
	Rand        func() float64
	Sleep       func(ctx context.Context, d time.Duration) error
}

// Backoff returns the delay before the retry that follows attempt
// (0-based): a random value in [0, min(MaxDelay, BaseDelay*2^attempt)).
// Full jitter spreads retries from many clients so they do not hit a
// recovering upstream in lockstep.
func (p Policy) Backoff(attempt int) time.Duration {
	ceiling := p.BaseDelay
	for i := 0; i < attempt && ceiling < p.MaxDelay; i++ {
		ceiling *= 2
	}
	ceiling = min(ceiling, p.MaxDelay)
	if ceiling <= 0 {
		return 0
	}
	r := p.Rand
	if r == nil {
		r = rand.Float64
	}
	return time.Duration(r() * float64(ceiling))
}

// Do calls fn until it returns a nil error, returns retryable=false, the
// attempts run out or ctx ends. It returns the number of attempts made and
// the last error.
func (p Policy) Do(ctx context.Context, fn func(ctx context.Context, attempt int) (retryable bool, err error)) (int, error) {
	maxAttempts := max(1, p.MaxAttempts)
	sleep := p.Sleep
	if sleep == nil {
		sleep = sleepCtx
	}
	for attempt := 0; ; attempt++ {
		retryable, err := fn(ctx, attempt)
		if err == nil {
			return attempt + 1, nil
		}
		if !retryable || attempt+1 >= maxAttempts {
			return attempt + 1, err
		}
		if serr := sleep(ctx, p.Backoff(attempt)); serr != nil {
			return attempt + 1, errors.Join(err, serr)
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
