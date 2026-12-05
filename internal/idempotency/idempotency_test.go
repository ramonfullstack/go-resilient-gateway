package idempotency

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// orderHandler creates an order per call and answers with its number.
func orderHandler(calls *atomic.Int64, status int) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		n := calls.Add(1)
		w.Header().Set("X-Order", string(rune('0'+n)))
		w.WriteHeader(status)
		_, _ = w.Write([]byte("order " + string(rune('0'+n)) + " for " + string(body)))
	})
}

func setup(status int) (http.Handler, *atomic.Int64, *fakeClock, *Store) {
	var calls atomic.Int64
	c := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	store := NewStore(time.Hour, 100, c.Now)
	h := Middleware(Options{Store: store, MaxBodyBytes: 1024})(orderHandler(&calls, status))
	return h, &calls, c, store
}

func post(h http.Handler, path, key, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	if key != "" {
		req.Header.Set(HeaderKey, key)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestReplaysTheFirstResponse(t *testing.T) {
	h, calls, _, _ := setup(http.StatusCreated)
	first := post(h, "/orders", "k1", `{"sku":1}`)
	second := post(h, "/orders", "k1", `{"sku":1}`)

	if calls.Load() != 1 {
		t.Fatalf("handler ran %d times, want 1", calls.Load())
	}
	if second.Code != http.StatusCreated || second.Body.String() != first.Body.String() {
		t.Fatalf("replay = %d %q, want %d %q", second.Code, second.Body, first.Code, first.Body)
	}
	if second.Header().Get(HeaderReplayed) != "true" || first.Header().Get(HeaderReplayed) != "" {
		t.Fatal("Idempotent-Replayed header wrong")
	}
	if second.Header().Get("X-Order") != "1" {
		t.Fatal("stored headers were not replayed")
	}
}

func TestDifferentBodyWithSameKeyIsRejected(t *testing.T) {
	h, calls, _, _ := setup(http.StatusCreated)
	post(h, "/orders", "k1", `{"sku":1}`)
	rec := post(h, "/orders", "k1", `{"sku":2}`)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422", rec.Code)
	}
	if calls.Load() != 1 {
		t.Fatal("a mismatched request reached the handler")
	}
}

func TestKeysAreScopedByPath(t *testing.T) {
	h, calls, _, _ := setup(http.StatusCreated)
	post(h, "/orders", "k1", "x")
	post(h, "/refunds", "k1", "x")
	if calls.Load() != 2 {
		t.Fatalf("handler ran %d times, want 2", calls.Load())
	}
}

func TestServerErrorsAreNotStored(t *testing.T) {
	h, calls, _, store := setup(http.StatusServiceUnavailable)
	post(h, "/orders", "k1", "x")
	post(h, "/orders", "k1", "x")
	if calls.Load() != 2 {
		t.Fatalf("handler ran %d times, want 2 (5xx must stay retryable)", calls.Load())
	}
	if store.Len() != 0 {
		t.Fatal("a failed request left its key claimed")
	}
}

func TestConcurrentDuplicateGets409(t *testing.T) {
	var calls atomic.Int64
	release := make(chan struct{})
	started := make(chan struct{})
	slow := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		close(started)
		<-release
		w.WriteHeader(http.StatusCreated)
	})
	h := Middleware(Options{Store: NewStore(time.Hour, 10, nil), MaxBodyBytes: 1024})(slow)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); post(h, "/orders", "k1", "x") }()
	<-started

	rec := post(h, "/orders", "k1", "x")
	close(release)
	wg.Wait()

	if rec.Code != http.StatusConflict || rec.Header().Get("Retry-After") != "1" {
		t.Fatalf("duplicate in flight = %d (Retry-After %q), want 409", rec.Code, rec.Header().Get("Retry-After"))
	}
	if calls.Load() != 1 {
		t.Fatal("the duplicate reached the handler")
	}
}

func TestKeysExpire(t *testing.T) {
	h, calls, clock, _ := setup(http.StatusCreated)
	post(h, "/orders", "k1", "x")
	clock.Advance(time.Hour)
	post(h, "/orders", "k1", "x")
	if calls.Load() != 2 {
		t.Fatal("an expired key was still replayed")
	}
}

func TestFullStoreRefusesNewKeys(t *testing.T) {
	var calls atomic.Int64
	h := Middleware(Options{Store: NewStore(time.Hour, 1, nil), MaxBodyBytes: 1024})(orderHandler(&calls, http.StatusCreated))
	post(h, "/orders", "k1", "x")
	if rec := post(h, "/orders", "k2", "x"); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
}

func TestPassThroughCases(t *testing.T) {
	h, calls, _, _ := setup(http.StatusCreated)
	post(h, "/orders", "", "x")
	post(h, "/orders", "", "x")
	req := httptest.NewRequest(http.MethodGet, "/orders", nil)
	req.Header.Set(HeaderKey, "k1")
	h.ServeHTTP(httptest.NewRecorder(), req)
	h.ServeHTTP(httptest.NewRecorder(), req)
	if calls.Load() != 4 {
		t.Fatalf("handler ran %d times, want 4", calls.Load())
	}
}

func TestInvalidKeysAndBodies(t *testing.T) {
	h, calls, _, _ := setup(http.StatusCreated)
	if rec := post(h, "/orders", "has space", "x"); rec.Code != http.StatusBadRequest {
		t.Fatalf("key with a space: status = %d, want 400", rec.Code)
	}
	if rec := post(h, "/orders", strings.Repeat("a", 256), "x"); rec.Code != http.StatusBadRequest {
		t.Fatalf("256-char key: status = %d, want 400", rec.Code)
	}
	if rec := post(h, "/orders", "k1", strings.Repeat("x", 2048)); rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("large body: status = %d, want 413", rec.Code)
	}
	if calls.Load() != 0 {
		t.Fatal("an invalid request reached the handler")
	}
}

func TestNothingWrittenReleasesTheKey(t *testing.T) {
	store := NewStore(time.Hour, 10, nil)
	silent := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	h := Middleware(Options{Store: store, MaxBodyBytes: 1024})(silent)
	post(h, "/orders", "k1", "x")
	if store.Len() != 0 {
		t.Fatal("an empty response was stored")
	}
}
