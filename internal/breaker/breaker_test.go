package breaker

import (
	"errors"
	"sync"
	"testing"
	"time"
)

type fakeClock struct{ t time.Time }

func (c *fakeClock) Now() time.Time          { return c.t }
func (c *fakeClock) Advance(d time.Duration) { c.t = c.t.Add(d) }

func setup(threshold int) (*Breaker, *fakeClock, *[]string) {
	c := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	var changes []string
	b := New(Settings{
		FailureThreshold: threshold,
		OpenTimeout:      10 * time.Second,
		Now:              c.Now,
		OnStateChange:    func(from, to State) { changes = append(changes, from.String()+"->"+to.String()) },
	})
	return b, c, &changes
}

func call(t *testing.T, b *Breaker, res Result) {
	t.Helper()
	done, err := b.Allow()
	if err != nil {
		t.Fatalf("Allow: %v", err)
	}
	done(res)
}

func TestOpensAfterConsecutiveFailures(t *testing.T) {
	b, _, changes := setup(3)
	call(t, b, Failure)
	call(t, b, Failure)
	if b.State() != Closed {
		t.Fatal("opened before reaching the threshold")
	}
	call(t, b, Failure)
	if b.State() != Open {
		t.Fatal("did not open at the threshold")
	}
	if _, err := b.Allow(); !errors.Is(err, ErrOpen) {
		t.Fatalf("Allow while open = %v, want ErrOpen", err)
	}
	if got := (*changes); len(got) != 1 || got[0] != "closed->open" {
		t.Fatalf("transitions = %v", got)
	}
}

func TestSuccessResetsTheFailureCount(t *testing.T) {
	b, _, _ := setup(3)
	call(t, b, Failure)
	call(t, b, Failure)
	call(t, b, Success)
	call(t, b, Failure)
	call(t, b, Failure)
	if b.State() != Closed {
		t.Fatal("non-consecutive failures opened the circuit")
	}
}

func TestIgnoreRecordsNothing(t *testing.T) {
	b, _, _ := setup(1)
	call(t, b, Ignore)
	if b.State() != Closed {
		t.Fatal("an ignored result opened the circuit")
	}
}

func TestHalfOpenProbeClosesOnSuccess(t *testing.T) {
	b, c, changes := setup(1)
	call(t, b, Failure)
	if got := b.RetryAfter(); got != 10*time.Second {
		t.Fatalf("RetryAfter = %v, want 10s", got)
	}
	c.Advance(10 * time.Second)
	if b.State() != HalfOpen {
		t.Fatal("did not move to half-open after the open timeout")
	}
	call(t, b, Success)
	if b.State() != Closed {
		t.Fatal("successful probe did not close the circuit")
	}
	want := []string{"closed->open", "open->half_open", "half_open->closed"}
	if len(*changes) != len(want) {
		t.Fatalf("transitions = %v, want %v", *changes, want)
	}
}

func TestHalfOpenProbeReopensOnFailure(t *testing.T) {
	b, c, _ := setup(1)
	call(t, b, Failure)
	c.Advance(10 * time.Second)
	call(t, b, Failure)
	if b.State() != Open {
		t.Fatal("failed probe did not reopen the circuit")
	}
	if got := b.RetryAfter(); got != 10*time.Second {
		t.Fatalf("open timer was not restarted: RetryAfter = %v", got)
	}
}

func TestHalfOpenLimitsConcurrentProbes(t *testing.T) {
	b, c, _ := setup(1)
	call(t, b, Failure)
	c.Advance(10 * time.Second)

	done, err := b.Allow()
	if err != nil {
		t.Fatalf("first probe rejected: %v", err)
	}
	if _, err := b.Allow(); !errors.Is(err, ErrOpen) {
		t.Fatal("a second concurrent probe was allowed")
	}
	done(Ignore)
	if _, err := b.Allow(); err != nil {
		t.Fatal("an ignored probe did not free its slot")
	}
}

func TestStaleResultsAreDropped(t *testing.T) {
	b, c, _ := setup(1)
	slow, _ := b.Allow() // admitted while closed
	call(t, b, Failure)  // opens
	c.Advance(10 * time.Second)
	call(t, b, Success) // half-open probe closes it again
	slow(Failure)       // late result from the old generation
	if b.State() != Closed {
		t.Fatal("a result from before the last transition changed the state")
	}
}

func TestDoneIsIdempotent(t *testing.T) {
	b, _, _ := setup(2)
	done, _ := b.Allow()
	done(Failure)
	done(Failure)
	if b.State() != Closed {
		t.Fatal("calling done twice counted twice")
	}
}

func TestConcurrentUse(t *testing.T) {
	b := New(Settings{FailureThreshold: 1000})
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				if done, err := b.Allow(); err == nil {
					if i%2 == 0 {
						done(Success)
					} else {
						done(Failure)
					}
				}
				_ = b.State()
			}
		}()
	}
	wg.Wait()
}
