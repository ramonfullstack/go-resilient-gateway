package ratelimit

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

type fakeClock struct{ t time.Time }

func (c *fakeClock) Now() time.Time          { return c.t }
func (c *fakeClock) Advance(d time.Duration) { c.t = c.t.Add(d) }

func newClock() *fakeClock { return &fakeClock{t: time.Unix(1_700_000_000, 0)} }

func TestAllowsBurstThenRejects(t *testing.T) {
	c := newClock()
	l := New(1, 3, c.Now)
	for i := range 3 {
		if ok, _ := l.Allow("a"); !ok {
			t.Fatalf("request %d within burst was rejected", i+1)
		}
	}
	ok, wait := l.Allow("a")
	if ok {
		t.Fatal("request over the burst was allowed")
	}
	if wait != time.Second {
		t.Fatalf("retry after = %v, want 1s", wait)
	}
}

func TestRefillsOverTime(t *testing.T) {
	c := newClock()
	l := New(2, 1, c.Now) // one token every 500ms
	l.Allow("a")
	if ok, _ := l.Allow("a"); ok {
		t.Fatal("empty bucket allowed a request")
	}
	c.Advance(500 * time.Millisecond)
	if ok, _ := l.Allow("a"); !ok {
		t.Fatal("bucket did not refill after 500ms")
	}
}

func TestRefillIsCappedAtBurst(t *testing.T) {
	c := newClock()
	l := New(10, 2, c.Now)
	c.Advance(time.Hour)
	allowed := 0
	for range 5 {
		if ok, _ := l.Allow("a"); ok {
			allowed++
		}
	}
	if allowed != 2 {
		t.Fatalf("allowed %d after a long idle period, want burst 2", allowed)
	}
}

func TestKeysAreIndependent(t *testing.T) {
	l := New(1, 1, newClock().Now)
	l.Allow("a")
	if ok, _ := l.Allow("b"); !ok {
		t.Fatal("one client's usage limited another client")
	}
}

func TestSweepDropsIdleBuckets(t *testing.T) {
	c := newClock()
	l := New(1, 1, c.Now)
	l.Allow("a")
	l.Allow("b")
	c.Advance(2 * time.Minute)
	l.Allow("c")
	if got := l.Len(); got != 1 {
		t.Fatalf("tracked buckets = %d after sweep, want 1", got)
	}
}

func TestMiddlewareRejectsWith429AndRetryAfter(t *testing.T) {
	l := New(1, 1, newClock().Now)
	rejected := 0
	h := Middleware(l, func(*http.Request) { rejected++ })(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))

	first := httptest.NewRecorder()
	h.ServeHTTP(first, httptest.NewRequest(http.MethodGet, "/", nil))
	if first.Code != http.StatusNoContent {
		t.Fatalf("first request status = %d", first.Code)
	}

	second := httptest.NewRecorder()
	h.ServeHTTP(second, httptest.NewRequest(http.MethodGet, "/", nil))
	if second.Code != http.StatusTooManyRequests {
		t.Fatalf("second request status = %d, want 429", second.Code)
	}
	if got := second.Header().Get("Retry-After"); got != "1" {
		t.Fatalf("Retry-After = %q, want 1", got)
	}
	if rejected != 1 {
		t.Fatalf("onReject called %d times, want 1", rejected)
	}
}

func TestMiddlewareIgnoresSpoofedForwardedFor(t *testing.T) {
	l := New(1, 1, newClock().Now)
	h := Middleware(l, nil)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	for i, xff := range []string{"10.0.0.1", "10.0.0.2"} {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Header.Set("X-Forwarded-For", xff)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if i == 1 && rec.Code != http.StatusTooManyRequests {
			t.Fatal("changing X-Forwarded-For bypassed the rate limit")
		}
	}
}
