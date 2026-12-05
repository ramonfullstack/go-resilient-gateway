// Package server wires the gateway: middleware chain, health, readiness
// and metrics endpoints.
package server

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/ramonfullstack/go-resilient-gateway/internal/breaker"
	"github.com/ramonfullstack/go-resilient-gateway/internal/config"
	"github.com/ramonfullstack/go-resilient-gateway/internal/httpx"
	"github.com/ramonfullstack/go-resilient-gateway/internal/idempotency"
	"github.com/ramonfullstack/go-resilient-gateway/internal/metrics"
	"github.com/ramonfullstack/go-resilient-gateway/internal/proxy"
	"github.com/ramonfullstack/go-resilient-gateway/internal/ratelimit"
	"github.com/ramonfullstack/go-resilient-gateway/internal/retry"
)

// Options lets callers (tests, the demo) replace time and transport.
type Options struct {
	Transport http.RoundTripper // nil means http.DefaultTransport
	Now       func() time.Time  // nil means time.Now
	Retry     *retry.Policy     // nil means built from config
	// OnBreakerChange is called on every transition, in addition to the
	// metric and log line. It runs under the breaker's lock.
	OnBreakerChange func(from, to breaker.State)
}

// Gateway is a configured gateway.
type Gateway struct {
	Handler  http.Handler
	Breaker  *breaker.Breaker
	Metrics  *metrics.Registry
	draining atomic.Bool
}

// StartDraining makes /readyz fail so load balancers stop sending traffic
// before the server shuts down.
func (g *Gateway) StartDraining() { g.draining.Store(true) }

// New builds a gateway from cfg.
func New(cfg config.Config, logger *slog.Logger, opts Options) *Gateway {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Transport == nil {
		opts.Transport = http.DefaultTransport
	}

	reg := metrics.NewRegistry()
	requests := reg.CounterVec("gateway_requests_total", "Requests proxied by the gateway, by method and status code.", "method", "code")
	latency := reg.Histogram("gateway_request_duration_seconds", "Time to answer a proxied request, retries included.", metrics.DefaultBuckets)
	attempts := reg.CounterVec("gateway_upstream_attempts_total", "Upstream attempts by outcome.", "outcome")
	rateLimited := reg.CounterVec("gateway_rate_limited_total", "Requests rejected by the rate limiter.")
	replays := reg.CounterVec("gateway_idempotent_replays_total", "Responses replayed from the idempotency store.")
	breakerState := reg.Gauge("gateway_circuit_breaker_state", "Circuit breaker state: 0 closed, 1 open, 2 half-open.")
	transitions := reg.CounterVec("gateway_circuit_breaker_transitions_total", "Circuit breaker transitions, by new state.", "to")

	g := &Gateway{Metrics: reg}
	g.Breaker = breaker.New(breaker.Settings{
		FailureThreshold:    cfg.BreakerFailures,
		OpenTimeout:         cfg.BreakerOpenTimeout,
		HalfOpenMaxRequests: cfg.BreakerHalfOpenMax,
		Now:                 opts.Now,
		OnStateChange: func(from, to breaker.State) {
			breakerState.Set(float64(to))
			transitions.Inc(to.String())
			logger.Warn("circuit breaker state change", "from", from.String(), "to", to.String())
			if opts.OnBreakerChange != nil {
				opts.OnBreakerChange(from, to)
			}
		},
	})

	policy := retry.Policy{MaxAttempts: cfg.RetryMaxAttempts, BaseDelay: cfg.RetryBaseDelay, MaxDelay: cfg.RetryMaxDelay}
	if opts.Retry != nil {
		policy = *opts.Retry
	}

	fwd := &proxy.Forwarder{
		Upstream:       cfg.UpstreamURL,
		Client:         proxy.NewClient(opts.Transport),
		Retry:          policy,
		Breaker:        g.Breaker,
		AttemptTimeout: cfg.AttemptTimeout,
		MaxBodyBytes:   cfg.MaxBodyBytes,
		Observe:        func(o string) { attempts.Inc(o) },
		Logger:         logger,
	}

	limiter := ratelimit.New(cfg.RateLimitRPS, cfg.RateLimitBurst, opts.Now)
	store := idempotency.NewStore(cfg.IdempotencyTTL, cfg.IdempotencyMaxKeys, opts.Now)

	var app http.Handler = fwd
	app = idempotency.Middleware(idempotency.Options{
		Store:        store,
		MaxBodyBytes: cfg.MaxBodyBytes,
		OnReplay:     func(*http.Request) { replays.Inc() },
	})(app)
	app = ratelimit.Middleware(limiter, func(*http.Request) { rateLimited.Inc() })(app)
	app = accessLog(logger, requests, latency)(app)
	app = requestID(app)

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if g.draining.Load() {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "draining"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready", "circuit": g.Breaker.State().String()})
	})
	mux.Handle("/metrics", reg.Handler())
	mux.Handle("/", app)

	g.Handler = mux
	return g
}

const headerRequestID = "X-Request-ID"

// requestID keeps a well-formed incoming X-Request-ID or generates one,
// and passes it upstream and back to the client.
func requestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get(headerRequestID)
		if !validRequestID(id) {
			id = newRequestID()
		}
		r.Header.Set(headerRequestID, id)
		w.Header().Set(headerRequestID, id)
		next.ServeHTTP(w, r.WithContext(httpx.WithRequestID(r.Context(), id)))
	})
}

func validRequestID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for _, c := range id {
		ok := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.'
		if !ok {
			return false
		}
	}
	return true
}

func newRequestID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

type statusWriter struct {
	http.ResponseWriter
	code int
}

func (s *statusWriter) WriteHeader(code int) {
	if s.code == 0 {
		s.code = code
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusWriter) Write(b []byte) (int, error) {
	if s.code == 0 {
		s.code = http.StatusOK
	}
	return s.ResponseWriter.Write(b)
}

func accessLog(logger *slog.Logger, requests *metrics.CounterVec, latency *metrics.Histogram) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			sw := &statusWriter{ResponseWriter: w}
			next.ServeHTTP(sw, r)
			code := sw.code
			if code == 0 {
				code = 499 // client closed the request before an answer
			}
			elapsed := time.Since(start)
			requests.Inc(r.Method, strconv.Itoa(code))
			latency.Observe(elapsed.Seconds())
			logger.Info("request",
				"request_id", httpx.RequestID(r.Context()),
				"method", r.Method,
				"path", r.URL.Path,
				"status", code,
				"duration_ms", elapsed.Milliseconds(),
				"attempts", w.Header().Get(proxy.HeaderAttempts),
			)
		})
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
