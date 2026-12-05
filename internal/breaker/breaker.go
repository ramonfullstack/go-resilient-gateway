// Package breaker implements a consecutive-failure circuit breaker with
// closed, open and half-open states.
package breaker

import (
	"errors"
	"sync"
	"time"
)

// State is the breaker state.
type State int

const (
	Closed State = iota
	Open
	HalfOpen
)

func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case Open:
		return "open"
	case HalfOpen:
		return "half_open"
	}
	return "unknown"
}

// Result is what the caller reports after a guarded call.
type Result int

const (
	// Success resets the failure count; in half-open it closes the circuit.
	Success Result = iota
	// Failure counts toward opening; in half-open it reopens the circuit.
	Failure
	// Ignore records nothing, for outcomes that say nothing about the
	// upstream's health, such as the client cancelling its request.
	Ignore
)

// ErrOpen is returned by Allow while the circuit rejects calls.
var ErrOpen = errors.New("breaker: circuit open")

// Settings configures a Breaker. Zero values get defaults.
type Settings struct {
	FailureThreshold    int           // consecutive failures that open the circuit (default 5)
	OpenTimeout         time.Duration // time in open before a probe is allowed (default 10s)
	HalfOpenMaxRequests int           // concurrent probes allowed in half-open (default 1)
	Now                 func() time.Time
	// OnStateChange runs with the breaker's lock held: it must not call
	// back into the breaker.
	OnStateChange func(from, to State)
}

// Breaker guards calls to one upstream. It is safe for concurrent use.
type Breaker struct {
	mu         sync.Mutex
	s          Settings
	state      State
	generation uint64 // bumped on every transition; stale results are dropped
	failures   int
	openedAt   time.Time
	inFlight   int
}

// New returns a closed breaker.
func New(s Settings) *Breaker {
	if s.FailureThreshold < 1 {
		s.FailureThreshold = 5
	}
	if s.OpenTimeout <= 0 {
		s.OpenTimeout = 10 * time.Second
	}
	if s.HalfOpenMaxRequests < 1 {
		s.HalfOpenMaxRequests = 1
	}
	if s.Now == nil {
		s.Now = time.Now
	}
	return &Breaker{s: s}
}

// State returns the current state.
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refresh(b.s.Now())
	return b.state
}

// RetryAfter returns how long until an open circuit lets a probe through,
// or 0 when it is not open.
func (b *Breaker) RetryAfter() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.s.Now()
	b.refresh(now)
	if b.state != Open {
		return 0
	}
	return max(0, b.s.OpenTimeout-now.Sub(b.openedAt))
}

// Allow asks to make one call. On success it returns done, which the
// caller must call exactly once with the outcome; extra calls are ignored.
func (b *Breaker) Allow() (done func(Result), err error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.refresh(b.s.Now())
	switch b.state {
	case Open:
		return nil, ErrOpen
	case HalfOpen:
		if b.inFlight >= b.s.HalfOpenMaxRequests {
			return nil, ErrOpen
		}
		b.inFlight++
	}

	gen := b.generation
	var once sync.Once
	return func(res Result) {
		once.Do(func() { b.record(gen, res) })
	}, nil
}

func (b *Breaker) record(gen uint64, res Result) {
	b.mu.Lock()
	defer b.mu.Unlock()

	// A call admitted before the last transition says nothing about the
	// current state: drop it.
	if gen != b.generation {
		return
	}
	now := b.s.Now()
	switch b.state {
	case Closed:
		switch res {
		case Success:
			b.failures = 0
		case Failure:
			b.failures++
			if b.failures >= b.s.FailureThreshold {
				b.setState(Open, now)
			}
		}
	case HalfOpen:
		b.inFlight--
		switch res {
		case Success:
			b.setState(Closed, now)
		case Failure:
			b.setState(Open, now)
		}
	}
}

func (b *Breaker) refresh(now time.Time) {
	if b.state == Open && now.Sub(b.openedAt) >= b.s.OpenTimeout {
		b.setState(HalfOpen, now)
	}
}

func (b *Breaker) setState(to State, now time.Time) {
	from := b.state
	if from == to {
		return
	}
	b.state = to
	b.generation++
	b.failures = 0
	b.inFlight = 0
	if to == Open {
		b.openedAt = now
	}
	if b.s.OnStateChange != nil {
		b.s.OnStateChange(from, to)
	}
}
