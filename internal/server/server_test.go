package server

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ramonfullstack/go-resilient-gateway/internal/config"
	"github.com/ramonfullstack/go-resilient-gateway/internal/retry"
)

// startGateway runs a real gateway over a real listener in front of upstream.
func startGateway(t *testing.T, upstream http.Handler, tweak func(*config.Config)) *httptest.Server {
	t.Helper()
	up := httptest.NewServer(upstream)
	t.Cleanup(up.Close)

	cfg := config.Defaults()
	cfg.UpstreamURL, _ = url.Parse(up.URL)
	if tweak != nil {
		tweak(&cfg)
	}
	fast := retry.Policy{MaxAttempts: cfg.RetryMaxAttempts, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond}
	gw := New(cfg, slog.New(slog.DiscardHandler), Options{Retry: &fast})
	srv := httptest.NewServer(gw.Handler)
	t.Cleanup(srv.Close)
	return srv
}

func send(t *testing.T, method, target, key, body string) (*http.Response, string) {
	t.Helper()
	req, _ := http.NewRequest(method, target, strings.NewReader(body))
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, string(b)
}

func TestIdempotentPostSurvivesRetriesAndDuplicates(t *testing.T) {
	var calls, orders atomic.Int64
	upstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable) // first attempt fails
			return
		}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]int64{"id": orders.Add(1)})
	})
	gw := startGateway(t, upstream, nil)

	first, body1 := send(t, http.MethodPost, gw.URL+"/orders", "order-42", `{"sku":"A"}`)
	second, body2 := send(t, http.MethodPost, gw.URL+"/orders", "order-42", `{"sku":"A"}`)

	if first.StatusCode != http.StatusCreated || first.Header.Get("X-Gateway-Attempts") != "2" {
		t.Fatalf("first: %d after %s attempts", first.StatusCode, first.Header.Get("X-Gateway-Attempts"))
	}
	if second.StatusCode != http.StatusCreated || body2 != body1 || second.Header.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("second: %d %q replayed=%q", second.StatusCode, body2, second.Header.Get("Idempotent-Replayed"))
	}
	if orders.Load() != 1 {
		t.Fatalf("orders created = %d, want exactly 1", orders.Load())
	}
}

func TestRequestIDIsPropagated(t *testing.T) {
	var seen atomic.Value
	gw := startGateway(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen.Store(r.Header.Get("X-Request-ID"))
	}), nil)

	req, _ := http.NewRequest(http.MethodGet, gw.URL+"/x", nil)
	req.Header.Set("X-Request-ID", "abc-123")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.Header.Get("X-Request-ID") != "abc-123" || seen.Load() != "abc-123" {
		t.Fatalf("response %q, upstream %v", resp.Header.Get("X-Request-ID"), seen.Load())
	}

	req.Header.Set("X-Request-ID", "bad id with spaces")
	resp, _ = http.DefaultClient.Do(req)
	resp.Body.Close()
	if id := resp.Header.Get("X-Request-ID"); len(id) != 32 {
		t.Fatalf("invalid incoming ID was not replaced: %q", id)
	}
}

func TestRateLimitApplies(t *testing.T) {
	gw := startGateway(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), func(c *config.Config) {
		c.RateLimitRPS = 0.001
		c.RateLimitBurst = 2
	})
	codes := []int{}
	for range 3 {
		resp, _ := send(t, http.MethodGet, gw.URL+"/x", "", "")
		codes = append(codes, resp.StatusCode)
	}
	if codes[0] != 200 || codes[1] != 200 || codes[2] != http.StatusTooManyRequests {
		t.Fatalf("codes = %v, want [200 200 429]", codes)
	}
}

func TestHealthReadinessAndMetrics(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer up.Close()
	cfg := config.Defaults()
	cfg.UpstreamURL, _ = url.Parse(up.URL)
	cfg.BreakerFailures = 2
	fast := retry.Policy{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond}
	g := New(cfg, slog.New(slog.DiscardHandler), Options{Retry: &fast})
	srv := httptest.NewServer(g.Handler)
	defer srv.Close()

	send(t, http.MethodGet, srv.URL+"/x", "", "") // opens the circuit

	if resp, body := send(t, http.MethodGet, srv.URL+"/healthz", "", ""); resp.StatusCode != 200 || !strings.Contains(body, "ok") {
		t.Fatalf("healthz: %d %s", resp.StatusCode, body)
	}
	if resp, body := send(t, http.MethodGet, srv.URL+"/readyz", "", ""); resp.StatusCode != 200 || !strings.Contains(body, `"circuit":"open"`) {
		t.Fatalf("readyz: %d %s", resp.StatusCode, body)
	}

	_, metrics := send(t, http.MethodGet, srv.URL+"/metrics", "", "")
	for _, want := range []string{
		`gateway_requests_total{method="GET",code="503"} 1`,
		`gateway_upstream_attempts_total{outcome="bad_status"} 2`,
		`gateway_upstream_attempts_total{outcome="circuit_open"} 1`,
		`gateway_circuit_breaker_state 1`,
		`gateway_circuit_breaker_transitions_total{to="open"} 1`,
	} {
		if !strings.Contains(metrics, want+"\n") {
			t.Fatalf("metrics missing %q:\n%s", want, metrics)
		}
	}

	g.StartDraining()
	if resp, _ := send(t, http.MethodGet, srv.URL+"/readyz", "", ""); resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("readyz while draining = %d, want 503", resp.StatusCode)
	}
}
