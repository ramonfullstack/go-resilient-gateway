package proxy

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ramonfullstack/go-resilient-gateway/internal/breaker"
	"github.com/ramonfullstack/go-resilient-gateway/internal/retry"
)

type fixture struct {
	upstream *httptest.Server
	fwd      *Forwarder
	calls    atomic.Int64
	mu       sync.Mutex
	outcomes []string
}

// newFixture starts an upstream that answers with statuses[i] on call i
// (the last status repeats).
func newFixture(t *testing.T, statuses ...int) *fixture {
	t.Helper()
	f := &fixture{}
	f.upstream = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := int(f.calls.Add(1)) - 1
		status := statuses[min(n, len(statuses)-1)]
		w.Header().Set("X-Seen-Path", r.URL.Path+"?"+r.URL.RawQuery)
		w.Header().Set("X-Seen-XFF", r.Header.Get("X-Forwarded-For"))
		w.Header().Set("X-Seen-Hop", r.Header.Get("Keep-Alive")+r.Header.Get("X-Remove-Me"))
		w.Header().Set("Connection", "close")
		body, _ := io.ReadAll(r.Body)
		w.WriteHeader(status)
		_, _ = w.Write(body)
	}))
	t.Cleanup(f.upstream.Close)

	u, _ := url.Parse(f.upstream.URL + "/base")
	f.fwd = &Forwarder{
		Upstream:       u,
		Client:         NewClient(http.DefaultTransport),
		Retry:          retry.Policy{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
		Breaker:        breaker.New(breaker.Settings{FailureThreshold: 10}),
		AttemptTimeout: time.Second,
		MaxBodyBytes:   1024,
		Observe: func(o string) {
			f.mu.Lock()
			f.outcomes = append(f.outcomes, o)
			f.mu.Unlock()
		},
	}
	return f
}

func (f *fixture) do(method, target, body string, header map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	for k, v := range header {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	f.fwd.ServeHTTP(rec, req)
	return rec
}

func TestForwardsPathQueryBodyAndHeaders(t *testing.T) {
	f := newFixture(t, http.StatusOK)
	rec := f.do(http.MethodPost, "/orders?x=1", "payload", map[string]string{
		"Keep-Alive":      "timeout=5",
		"Connection":      "X-Remove-Me",
		"X-Remove-Me":     "secret",
		"X-Forwarded-For": "203.0.113.9",
	})
	if rec.Code != http.StatusOK || rec.Body.String() != "payload" {
		t.Fatalf("got %d %q", rec.Code, rec.Body)
	}
	if got := rec.Header().Get("X-Seen-Path"); got != "/base/orders?x=1" {
		t.Fatalf("upstream saw path %q", got)
	}
	if got := rec.Header().Get("X-Seen-XFF"); got != "203.0.113.9, 192.0.2.1" {
		t.Fatalf("upstream saw X-Forwarded-For %q", got)
	}
	if got := rec.Header().Get("X-Seen-Hop"); got != "" {
		t.Fatalf("hop-by-hop headers were forwarded: %q", got)
	}
	if rec.Header().Get("Connection") != "" {
		t.Fatal("hop-by-hop response header was returned")
	}
	if rec.Header().Get(HeaderAttempts) != "1" {
		t.Fatalf("attempts header = %q", rec.Header().Get(HeaderAttempts))
	}
}

func TestRetriesIdempotentRequestsOnTransientStatus(t *testing.T) {
	f := newFixture(t, http.StatusServiceUnavailable, http.StatusBadGateway, http.StatusOK)
	rec := f.do(http.MethodGet, "/x", "", nil)
	if rec.Code != http.StatusOK || f.calls.Load() != 3 {
		t.Fatalf("status %d after %d calls, want 200 after 3", rec.Code, f.calls.Load())
	}
	if rec.Header().Get(HeaderAttempts) != "3" {
		t.Fatalf("attempts header = %q", rec.Header().Get(HeaderAttempts))
	}
	want := []string{OutcomeBadStatus, OutcomeBadStatus, OutcomeOK}
	if strings.Join(f.outcomes, ",") != strings.Join(want, ",") {
		t.Fatalf("outcomes = %v, want %v", f.outcomes, want)
	}
}

func TestReturnsLastUpstreamResponseWhenRetriesRunOut(t *testing.T) {
	f := newFixture(t, http.StatusServiceUnavailable)
	rec := f.do(http.MethodGet, "/x", "", nil)
	if rec.Code != http.StatusServiceUnavailable || f.calls.Load() != 3 {
		t.Fatalf("status %d after %d calls, want 503 after 3", rec.Code, f.calls.Load())
	}
}

func TestDoesNotRetryPostWithoutKey(t *testing.T) {
	f := newFixture(t, http.StatusServiceUnavailable, http.StatusOK)
	rec := f.do(http.MethodPost, "/orders", "x", nil)
	if rec.Code != http.StatusServiceUnavailable || f.calls.Load() != 1 {
		t.Fatalf("status %d after %d calls, want 503 after 1", rec.Code, f.calls.Load())
	}
}

func TestRetriesPostWithIdempotencyKey(t *testing.T) {
	f := newFixture(t, http.StatusServiceUnavailable, http.StatusCreated)
	rec := f.do(http.MethodPost, "/orders", "x", map[string]string{"Idempotency-Key": "k1"})
	if rec.Code != http.StatusCreated || f.calls.Load() != 2 || rec.Body.String() != "x" {
		t.Fatalf("status %d body %q after %d calls", rec.Code, rec.Body, f.calls.Load())
	}
}

func TestDoesNotRetryInternalServerError(t *testing.T) {
	f := newFixture(t, http.StatusInternalServerError, http.StatusOK)
	rec := f.do(http.MethodGet, "/x", "", nil)
	if rec.Code != http.StatusInternalServerError || f.calls.Load() != 1 {
		t.Fatalf("status %d after %d calls, want 500 after 1", rec.Code, f.calls.Load())
	}
}

func TestOpenCircuitFailsFastWithoutCallingUpstream(t *testing.T) {
	f := newFixture(t, http.StatusServiceUnavailable)
	f.fwd.Breaker = breaker.New(breaker.Settings{FailureThreshold: 2, OpenTimeout: time.Minute})
	f.do(http.MethodGet, "/x", "", nil) // 2 failures open it; the 3rd attempt is rejected
	before := f.calls.Load()
	rec := f.do(http.MethodGet, "/x", "", nil)
	if rec.Code != http.StatusServiceUnavailable || f.calls.Load() != before {
		t.Fatalf("status %d, upstream calls %d -> %d", rec.Code, before, f.calls.Load())
	}
	if !strings.Contains(rec.Body.String(), "circuit is open") || rec.Header().Get("Retry-After") != "60" {
		t.Fatalf("body %q, Retry-After %q", rec.Body, rec.Header().Get("Retry-After"))
	}
}

func TestAttemptTimeoutGives504(t *testing.T) {
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(time.Second):
		case <-r.Context().Done():
		}
	}))
	defer slow.Close()
	f := newFixture(t, http.StatusOK)
	f.fwd.Upstream, _ = url.Parse(slow.URL)
	f.fwd.AttemptTimeout = 20 * time.Millisecond
	f.fwd.Retry.MaxAttempts = 2

	rec := f.do(http.MethodGet, "/x", "", nil)
	if rec.Code != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want 504", rec.Code)
	}
	if rec.Header().Get(HeaderAttempts) != "2" {
		t.Fatalf("attempts = %q, want 2", rec.Header().Get(HeaderAttempts))
	}
}

func TestUnreachableUpstreamGives502(t *testing.T) {
	f := newFixture(t, http.StatusOK)
	f.upstream.Close()
	rec := f.do(http.MethodGet, "/x", "", nil)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", rec.Code)
	}
}

func TestBodyLimits(t *testing.T) {
	f := newFixture(t, http.StatusOK)
	if rec := f.do(http.MethodPost, "/x", strings.Repeat("a", 2048), nil); rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("large request: status = %d, want 413", rec.Code)
	}
	f.fwd.MaxBodyBytes = 4
	if rec := f.do(http.MethodPost, "/x", "abcdef", nil); rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestLargeUpstreamResponseGives502(t *testing.T) {
	f := newFixture(t, http.StatusOK)
	f.fwd.MaxBodyBytes = 8
	rec := f.do(http.MethodPost, "/x", "12345678", nil) // echoed back: 8 bytes is fine
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	big := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(strings.Repeat("z", 100)))
	}))
	defer big.Close()
	f.fwd.Upstream, _ = url.Parse(big.URL)
	if rec := f.do(http.MethodGet, "/x", "", nil); rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", rec.Code)
	}
}

func TestDoesNotFollowRedirects(t *testing.T) {
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://example.invalid/elsewhere", http.StatusFound)
	}))
	defer redirect.Close()
	f := newFixture(t, http.StatusOK)
	f.fwd.Upstream, _ = url.Parse(redirect.URL)
	rec := f.do(http.MethodGet, "/x", "", nil)
	if rec.Code != http.StatusFound || rec.Header().Get("Location") != "http://example.invalid/elsewhere" {
		t.Fatalf("status %d Location %q", rec.Code, rec.Header().Get("Location"))
	}
}

func TestClientCancellationDoesNotTripTheBreaker(t *testing.T) {
	hang := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer hang.Close()
	f := newFixture(t, http.StatusOK)
	f.fwd.Upstream, _ = url.Parse(hang.URL)
	f.fwd.Breaker = breaker.New(breaker.Settings{FailureThreshold: 1})

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodGet, "/x", nil).WithContext(ctx)
	go func() { time.Sleep(20 * time.Millisecond); cancel() }()
	f.fwd.ServeHTTP(httptest.NewRecorder(), req)

	if f.fwd.Breaker.State() != breaker.Closed {
		t.Fatal("a cancelled client request opened the circuit")
	}
}
