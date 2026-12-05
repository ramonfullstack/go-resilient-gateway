package retry

import (
	"context"
	"errors"
	"testing"
	"time"
)

var errBoom = errors.New("boom")

func noSleep(slept *[]time.Duration) func(context.Context, time.Duration) error {
	return func(ctx context.Context, d time.Duration) error {
		*slept = append(*slept, d)
		return ctx.Err()
	}
}

func TestStopsOnSuccess(t *testing.T) {
	var slept []time.Duration
	p := Policy{MaxAttempts: 5, BaseDelay: time.Millisecond, MaxDelay: time.Second, Sleep: noSleep(&slept)}
	n, err := p.Do(context.Background(), func(_ context.Context, attempt int) (bool, error) {
		if attempt < 2 {
			return true, errBoom
		}
		return false, nil
	})
	if err != nil || n != 3 {
		t.Fatalf("Do = (%d, %v), want (3, nil)", n, err)
	}
	if len(slept) != 2 {
		t.Fatalf("slept %d times, want 2", len(slept))
	}
}

func TestStopsOnNonRetryableError(t *testing.T) {
	p := Policy{MaxAttempts: 5, Sleep: func(context.Context, time.Duration) error { return nil }}
	n, err := p.Do(context.Background(), func(context.Context, int) (bool, error) { return false, errBoom })
	if n != 1 || !errors.Is(err, errBoom) {
		t.Fatalf("Do = (%d, %v), want (1, boom)", n, err)
	}
}

func TestGivesUpAfterMaxAttempts(t *testing.T) {
	p := Policy{MaxAttempts: 3, Sleep: func(context.Context, time.Duration) error { return nil }}
	n, err := p.Do(context.Background(), func(context.Context, int) (bool, error) { return true, errBoom })
	if n != 3 || !errors.Is(err, errBoom) {
		t.Fatalf("Do = (%d, %v), want (3, boom)", n, err)
	}
}

func TestZeroMaxAttemptsStillTriesOnce(t *testing.T) {
	calls := 0
	_, _ = Policy{}.Do(context.Background(), func(context.Context, int) (bool, error) { calls++; return true, errBoom })
	if calls != 1 {
		t.Fatalf("calls = %d, want 1", calls)
	}
}

func TestStopsWhenContextEndsDuringBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	p := Policy{MaxAttempts: 5, BaseDelay: time.Hour, MaxDelay: time.Hour, Rand: func() float64 { return 0.5 }}
	calls := 0
	go func() { time.Sleep(10 * time.Millisecond); cancel() }()
	n, err := p.Do(ctx, func(context.Context, int) (bool, error) { calls++; return true, errBoom })
	if calls != 1 || n != 1 {
		t.Fatalf("calls = %d, n = %d, want 1", calls, n)
	}
	if !errors.Is(err, errBoom) || !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want both the last error and context.Canceled", err)
	}
}

func TestBackoffGrowsAndIsCapped(t *testing.T) {
	p := Policy{BaseDelay: 100 * time.Millisecond, MaxDelay: time.Second, Rand: func() float64 { return 0.999999 }}
	want := []time.Duration{100, 200, 400, 800, 1000, 1000}
	for attempt, w := range want {
		got := p.Backoff(attempt)
		ceiling := w * time.Millisecond
		if got > ceiling || got < ceiling*99/100 {
			t.Fatalf("Backoff(%d) = %v, want just under %v", attempt, got, ceiling)
		}
	}
}

func TestBackoffIsJittered(t *testing.T) {
	p := Policy{BaseDelay: time.Second, MaxDelay: time.Second, Rand: func() float64 { return 0 }}
	if got := p.Backoff(3); got != 0 {
		t.Fatalf("Backoff with rand=0 = %v, want 0 (full jitter)", got)
	}
}

func TestBackoffDoesNotOverflow(t *testing.T) {
	p := Policy{BaseDelay: time.Second, MaxDelay: time.Minute, Rand: func() float64 { return 0.5 }}
	if got := p.Backoff(1000); got != 30*time.Second {
		t.Fatalf("Backoff(1000) = %v, want 30s", got)
	}
}
