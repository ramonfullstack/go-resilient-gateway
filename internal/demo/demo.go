// Package demo runs scripted scenarios through a real gateway against an
// in-process, deliberately unreliable upstream. Time is virtual, so a
// scenario that spans many seconds of backoff and open-circuit waits runs
// in milliseconds and is reproducible from its seed. It powers the live
// demo; the gateway code it exercises is the same one cmd/gateway runs.
package demo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/ramonfullstack/go-resilient-gateway/internal/breaker"
	"github.com/ramonfullstack/go-resilient-gateway/internal/config"
	"github.com/ramonfullstack/go-resilient-gateway/internal/idempotency"
	"github.com/ramonfullstack/go-resilient-gateway/internal/proxy"
	"github.com/ramonfullstack/go-resilient-gateway/internal/retry"
	"github.com/ramonfullstack/go-resilient-gateway/internal/server"
)

// Scenario names.
const (
	Retries     = "retries"
	Breaker     = "breaker"
	Idempotency = "idempotency"
)

// Params selects and tunes a scenario. Values are clamped to safe ranges.
type Params struct {
	Scenario string  `json:"scenario"`
	FailRate float64 `json:"failRate"` // retries scenario: share of upstream calls that fail
	Requests int     `json:"requests"` // retries scenario: number of client requests
	Seed     uint64  `json:"seed"`
}

// UpstreamCall is one attempt as seen by the upstream.
type UpstreamCall struct {
	Status int    `json:"status"`
	Note   string `json:"note,omitempty"`
}

// Event is one client request through the gateway.
type Event struct {
	N              int            `json:"n"`
	AtMs           int64          `json:"atMs"`
	Label          string         `json:"label"`
	Method         string         `json:"method"`
	Path           string         `json:"path"`
	IdempotencyKey string         `json:"idempotencyKey,omitempty"`
	Status         int            `json:"status"`
	Attempts       int            `json:"attempts"`
	Replayed       bool           `json:"replayed"`
	Upstream       []UpstreamCall `json:"upstream"`
	Circuit        string         `json:"circuit"`
	Body           string         `json:"body"`
}

// Transition is a circuit breaker state change.
type Transition struct {
	AtMs int64  `json:"atMs"`
	From string `json:"from"`
	To   string `json:"to"`
}

// Summary aggregates a run.
type Summary struct {
	Requests       int  `json:"requests"`
	Succeeded      int  `json:"succeeded"`
	Failed         int  `json:"failed"`
	UpstreamCalls  int  `json:"upstreamCalls"`
	Retries        int  `json:"retries"`
	FastFailures   int  `json:"fastFailures"`
	Replays        int  `json:"replays"`
	OrdersCreated  int  `json:"ordersCreated"`
	DurationMs     int  `json:"durationMs"`
	BreakerOpened  int  `json:"breakerOpened"`
	FinalCircuitUp bool `json:"finalCircuitClosed"`
}

// Result is a complete run.
type Result struct {
	Params      Params       `json:"params"`
	Config      RunConfig    `json:"config"`
	Events      []Event      `json:"events"`
	Transitions []Transition `json:"transitions"`
	Summary     Summary      `json:"summary"`
	Metrics     string       `json:"metrics"`
}

// RunConfig is the gateway configuration a scenario used.
type RunConfig struct {
	MaxAttempts      int    `json:"maxAttempts"`
	BaseDelay        string `json:"baseDelay"`
	MaxDelay         string `json:"maxDelay"`
	AttemptTimeout   string `json:"attemptTimeout"`
	BreakerFailures  int    `json:"breakerFailures"`
	BreakerOpenAfter string `json:"breakerOpenTimeout"`
}

// ErrUnknownScenario is returned for an unsupported scenario name.
var ErrUnknownScenario = errors.New("demo: unknown scenario (use retries, breaker or idempotency)")

type clock struct {
	mu    sync.Mutex
	start time.Time
	now   time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func (c *clock) ms() int64 { return c.Now().Sub(c.start).Milliseconds() }

// upstream is the in-process service behind the gateway.
type upstream struct {
	mu      sync.Mutex
	clock   *clock
	decide  func(call int, r *http.Request) (status int, note string)
	calls   []UpstreamCall
	total   int
	orders  int
	latency time.Duration
}

func (u *upstream) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.clock.Advance(u.latency)
	u.total++
	status, note := u.decide(u.total, r)
	w.Header().Set("Content-Type", "application/json")
	if status >= 400 {
		u.calls = append(u.calls, UpstreamCall{Status: status, Note: note})
		w.WriteHeader(status)
		_, _ = fmt.Fprintf(w, `{"error":%q}`, note)
		return
	}
	if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/orders") {
		u.orders++
		note = fmt.Sprintf("order #%d created", u.orders)
		u.calls = append(u.calls, UpstreamCall{Status: http.StatusCreated, Note: note})
		w.WriteHeader(http.StatusCreated)
		_, _ = fmt.Fprintf(w, `{"orderId":%d}`, u.orders)
		return
	}
	u.calls = append(u.calls, UpstreamCall{Status: status, Note: note})
	w.WriteHeader(status)
	_, _ = w.Write([]byte(`{"message":"hello from upstream"}`))
}

func (u *upstream) take() []UpstreamCall {
	u.mu.Lock()
	defer u.mu.Unlock()
	c := u.calls
	u.calls = nil
	return c
}

// handlerTransport sends requests straight to an http.Handler, so the
// demo needs no network.
type handlerTransport struct{ h http.Handler }

func (t handlerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if err := r.Context().Err(); err != nil {
		return nil, err
	}
	rec := httptest.NewRecorder()
	t.h.ServeHTTP(rec, r)
	resp := rec.Result()
	resp.Request = r
	return resp, nil
}

type step struct {
	label  string
	method string
	path   string
	key    string
	body   string
	gap    time.Duration // virtual time before this request
}

// Run executes a scenario.
func Run(p Params) (*Result, error) {
	p = clamp(p)
	rng := rand.New(rand.NewPCG(p.Seed, p.Seed^0x9e3779b97f4a7c15))
	clk := &clock{start: time.Unix(1_700_000_000, 0)}
	clk.now = clk.start

	up := &upstream{clock: clk, latency: 20 * time.Millisecond}
	cfg := config.Defaults()
	cfg.UpstreamURL, _ = url.Parse("http://upstream.demo")
	cfg.RateLimitRPS, cfg.RateLimitBurst = 1000, 1000

	var steps []step
	switch p.Scenario {
	case Retries:
		cfg.BreakerFailures = 8
		up.decide = func(int, *http.Request) (int, string) {
			if rng.Float64() < p.FailRate {
				return http.StatusServiceUnavailable, "transient failure"
			}
			return http.StatusOK, "ok"
		}
		for i := range p.Requests {
			steps = append(steps, step{label: fmt.Sprintf("GET #%d", i+1), method: http.MethodGet, path: "/hello", gap: 200 * time.Millisecond})
		}
	case Breaker:
		cfg.RetryMaxAttempts = 2
		cfg.BreakerFailures = 3
		cfg.BreakerOpenTimeout = 4 * time.Second
		outageEnds := clk.start.Add(5 * time.Second)
		up.decide = func(int, *http.Request) (int, string) {
			if clk.Now().Before(outageEnds) {
				return http.StatusServiceUnavailable, "outage"
			}
			return http.StatusOK, "recovered"
		}
		for i := range 10 {
			steps = append(steps, step{label: fmt.Sprintf("GET #%d", i+1), method: http.MethodGet, path: "/hello", gap: time.Second})
		}
	case Idempotency:
		up.decide = func(call int, r *http.Request) (int, string) {
			if call == 1 {
				return http.StatusServiceUnavailable, "lost before commit"
			}
			if r.Header.Get(idempotency.HeaderKey) == "" && call == 3 {
				return http.StatusServiceUnavailable, "transient failure"
			}
			return http.StatusOK, "ok"
		}
		steps = []step{
			{label: "Create order (key A)", method: http.MethodPost, path: "/orders", key: "order-A", body: `{"sku":"book","qty":1}`},
			{label: "Client retries (key A)", method: http.MethodPost, path: "/orders", key: "order-A", body: `{"sku":"book","qty":1}`, gap: time.Second},
			{label: "Same key, different body", method: http.MethodPost, path: "/orders", key: "order-A", body: `{"sku":"book","qty":9}`, gap: time.Second},
			{label: "No key: not retried", method: http.MethodPost, path: "/orders", body: `{"sku":"pen","qty":1}`, gap: time.Second},
			{label: "New order (key B)", method: http.MethodPost, path: "/orders", key: "order-B", body: `{"sku":"pen","qty":2}`, gap: time.Second},
			{label: "Client retries (key B)", method: http.MethodPost, path: "/orders", key: "order-B", body: `{"sku":"pen","qty":2}`, gap: time.Second},
		}
	default:
		return nil, ErrUnknownScenario
	}

	var transitions []Transition
	policy := retry.Policy{
		MaxAttempts: cfg.RetryMaxAttempts,
		BaseDelay:   cfg.RetryBaseDelay,
		MaxDelay:    cfg.RetryMaxDelay,
		Rand:        rng.Float64,
		Sleep: func(ctx context.Context, d time.Duration) error {
			clk.Advance(d)
			return ctx.Err()
		},
	}
	gw := server.New(cfg, slog.New(slog.DiscardHandler), server.Options{
		Transport: handlerTransport{h: up},
		Now:       clk.Now,
		Retry:     &policy,
		OnBreakerChange: func(from, to breaker.State) {
			transitions = append(transitions, Transition{AtMs: clk.ms(), From: from.String(), To: to.String()})
		},
	})

	res := &Result{
		Params: p,
		Config: RunConfig{
			MaxAttempts:      cfg.RetryMaxAttempts,
			BaseDelay:        cfg.RetryBaseDelay.String(),
			MaxDelay:         cfg.RetryMaxDelay.String(),
			AttemptTimeout:   cfg.AttemptTimeout.String(),
			BreakerFailures:  cfg.BreakerFailures,
			BreakerOpenAfter: cfg.BreakerOpenTimeout.String(),
		},
	}

	for i, s := range steps {
		clk.Advance(s.gap)
		at := clk.ms()
		req := httptest.NewRequest(s.method, s.path, strings.NewReader(s.body))
		if s.body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		if s.key != "" {
			req.Header.Set(idempotency.HeaderKey, s.key)
		}
		rec := httptest.NewRecorder()
		gw.Handler.ServeHTTP(rec, req)

		ev := Event{
			N:              i + 1,
			AtMs:           at,
			Label:          s.label,
			Method:         s.method,
			Path:           s.path,
			IdempotencyKey: s.key,
			Status:         rec.Code,
			Replayed:       rec.Header().Get(idempotency.HeaderReplayed) == "true",
			Upstream:       up.take(),
			Circuit:        gw.Breaker.State().String(),
			Body:           compact(rec.Body.String()),
		}
		if ev.Upstream == nil {
			ev.Upstream = []UpstreamCall{}
		}
		if !ev.Replayed {
			fmt.Sscan(rec.Header().Get(proxy.HeaderAttempts), &ev.Attempts)
		}
		res.Events = append(res.Events, ev)
	}

	res.Transitions = transitions
	if res.Transitions == nil {
		res.Transitions = []Transition{}
	}
	var sb strings.Builder
	_ = gw.Metrics.WriteText(&sb)
	res.Metrics = sb.String()
	res.Summary = summarize(res, up, clk)
	return res, nil
}

func summarize(res *Result, up *upstream, clk *clock) Summary {
	s := Summary{Requests: len(res.Events), OrdersCreated: up.orders, UpstreamCalls: up.total, DurationMs: int(clk.ms())}
	for _, e := range res.Events {
		if e.Status < 400 {
			s.Succeeded++
		} else {
			s.Failed++
		}
		if e.Replayed {
			s.Replays++
		}
		if e.Attempts > 1 {
			s.Retries += e.Attempts - 1
		}
		if e.Attempts >= 1 && len(e.Upstream) < e.Attempts {
			s.FastFailures += e.Attempts - len(e.Upstream)
		}
	}
	for _, t := range res.Transitions {
		if t.To == "open" {
			s.BreakerOpened++
		}
	}
	s.FinalCircuitUp = len(res.Events) == 0 || res.Events[len(res.Events)-1].Circuit == "closed"
	return s
}

func clamp(p Params) Params {
	if p.Scenario == "" {
		p.Scenario = Retries
	}
	p.FailRate = min(max(p.FailRate, 0), 0.9)
	if p.Requests <= 0 {
		p.Requests = 12
	}
	p.Requests = min(p.Requests, 30)
	if p.Seed == 0 {
		p.Seed = 42
	}
	return p
}

func compact(s string) string {
	var v any
	if json.Unmarshal([]byte(s), &v) == nil {
		if b, err := json.Marshal(v); err == nil {
			s = string(b)
		}
	}
	if len(s) > 200 {
		s = s[:200] + "…"
	}
	return s
}
