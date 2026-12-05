// Package proxy forwards requests to one upstream with per-attempt
// timeouts, retries and a circuit breaker.
package proxy

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/ramonfullstack/go-resilient-gateway/internal/breaker"
	"github.com/ramonfullstack/go-resilient-gateway/internal/httpx"
	"github.com/ramonfullstack/go-resilient-gateway/internal/retry"
)

// HeaderAttempts reports how many upstream attempts a response took.
const HeaderAttempts = "X-Gateway-Attempts"

// Attempt outcomes passed to Forwarder.Observe.
const (
	OutcomeOK          = "ok"
	OutcomeBadStatus   = "bad_status"
	OutcomeError       = "error"
	OutcomeCircuitOpen = "circuit_open"
	OutcomeCanceled    = "canceled"
)

var (
	errRetryableStatus  = errors.New("proxy: upstream returned a retryable status")
	errResponseTooLarge = errors.New("proxy: upstream response too large")
)

// hopHeaders are connection-specific and must not be forwarded (RFC 9110 §7.6.1).
var hopHeaders = []string{
	"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate",
	"Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade",
}

// Forwarder is an http.Handler that sends each request to Upstream.
//
// Request and response bodies are buffered (bounded by MaxBodyBytes) so a
// request can be replayed on retry and a response can be inspected before
// it is sent. That rules out streaming, which this gateway does not need.
type Forwarder struct {
	Upstream       *url.URL
	Client         *http.Client
	Retry          retry.Policy
	Breaker        *breaker.Breaker
	AttemptTimeout time.Duration
	MaxBodyBytes   int64
	Observe        func(outcome string) // may be nil
	Logger         *slog.Logger         // may be nil
}

// NewClient returns an HTTP client suited to the forwarder: it does not
// follow redirects (they are returned to the caller as they are).
func NewClient(rt http.RoundTripper) *http.Client {
	return &http.Client{
		Transport: rt,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

type upstreamResponse struct {
	status int
	header http.Header
	body   []byte
}

func (f *Forwarder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, f.MaxBodyBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			httpx.WriteError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		httpx.WriteError(w, http.StatusBadRequest, "could not read request body")
		return
	}

	// Only retry what is safe to repeat: idempotent methods, or requests
	// the client made idempotent with a key.
	retryable := isIdempotent(r.Method) || r.Header.Get("Idempotency-Key") != ""

	var last *upstreamResponse
	attempts, err := f.Retry.Do(r.Context(), func(ctx context.Context, attempt int) (bool, error) {
		last = nil
		done, err := f.Breaker.Allow()
		if err != nil {
			f.observe(OutcomeCircuitOpen)
			return false, err
		}
		resp, err := f.roundTrip(ctx, r, body)
		switch {
		case err != nil && r.Context().Err() != nil:
			// The client went away: that says nothing about the upstream.
			done(breaker.Ignore)
			f.observe(OutcomeCanceled)
			return false, err
		case errors.Is(err, errResponseTooLarge):
			done(breaker.Ignore)
			f.observe(OutcomeError)
			return false, err
		case err != nil:
			done(breaker.Failure)
			f.observe(OutcomeError)
			f.log(r, "upstream attempt failed", "attempt", attempt+1, "error", err.Error())
			return retryable, err
		case isRetryableStatus(resp.status):
			done(breaker.Failure)
			f.observe(OutcomeBadStatus)
			last = resp
			return retryable, errRetryableStatus
		default:
			if resp.status >= 500 {
				done(breaker.Failure)
			} else {
				done(breaker.Success)
			}
			f.observe(OutcomeOK)
			last = resp
			return false, nil
		}
	})

	w.Header().Set(HeaderAttempts, strconv.Itoa(attempts))
	switch {
	case last != nil && (err == nil || errors.Is(err, errRetryableStatus)):
		writeUpstream(w, last)
	case r.Context().Err() != nil:
		// Nobody is listening; nothing useful to write.
	case errors.Is(err, breaker.ErrOpen):
		secs := max(1, int(f.Breaker.RetryAfter().Round(time.Second)/time.Second))
		w.Header().Set("Retry-After", strconv.Itoa(secs))
		httpx.WriteError(w, http.StatusServiceUnavailable, "upstream circuit is open")
	case errors.Is(err, context.DeadlineExceeded):
		httpx.WriteError(w, http.StatusGatewayTimeout, "upstream timed out")
	case errors.Is(err, errResponseTooLarge):
		httpx.WriteError(w, http.StatusBadGateway, "upstream response too large")
	default:
		httpx.WriteError(w, http.StatusBadGateway, "upstream unavailable")
	}
}

func (f *Forwarder) roundTrip(ctx context.Context, in *http.Request, body []byte) (*upstreamResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, f.AttemptTimeout)
	defer cancel()

	target := *f.Upstream
	target.Path = singleJoiningSlash(f.Upstream.Path, in.URL.Path)
	target.RawPath = ""
	target.RawQuery = joinQuery(f.Upstream.RawQuery, in.URL.RawQuery)

	out, err := http.NewRequestWithContext(ctx, in.Method, target.String(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	out.Header = in.Header.Clone()
	removeHopHeaders(out.Header)
	if ip := httpx.ClientIP(in); ip != "" {
		if prior := out.Header.Values("X-Forwarded-For"); len(prior) > 0 {
			ip = strings.Join(prior, ", ") + ", " + ip
		}
		out.Header.Set("X-Forwarded-For", ip)
	}
	out.Header.Set("X-Forwarded-Host", in.Host)
	proto := "http"
	if in.TLS != nil {
		proto = "https"
	}
	out.Header.Set("X-Forwarded-Proto", proto)
	out.Host = f.Upstream.Host

	resp, err := f.Client.Do(out)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	b, err := io.ReadAll(io.LimitReader(resp.Body, f.MaxBodyBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > f.MaxBodyBytes {
		return nil, errResponseTooLarge
	}
	h := resp.Header.Clone()
	removeHopHeaders(h)
	return &upstreamResponse{status: resp.StatusCode, header: h, body: b}, nil
}

func (f *Forwarder) observe(outcome string) {
	if f.Observe != nil {
		f.Observe(outcome)
	}
}

func (f *Forwarder) log(r *http.Request, msg string, args ...any) {
	if f.Logger != nil {
		f.Logger.Warn(msg, append([]any{"request_id", httpx.RequestID(r.Context())}, args...)...)
	}
}

func writeUpstream(w http.ResponseWriter, resp *upstreamResponse) {
	for k, vs := range resp.header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.status)
	_, _ = w.Write(resp.body)
}

func removeHopHeaders(h http.Header) {
	// Headers named in Connection are hop-by-hop too.
	for _, v := range h.Values("Connection") {
		for _, name := range strings.Split(v, ",") {
			if name = strings.TrimSpace(name); name != "" {
				h.Del(name)
			}
		}
	}
	for _, name := range hopHeaders {
		h.Del(name)
	}
}

func isIdempotent(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodPut, http.MethodDelete, http.MethodTrace:
		return true
	}
	return false
}

// isRetryableStatus is true for statuses that signal a transient upstream
// or intermediary problem. A 500 is not retried: it is often a bug that
// will fail the same way again.
func isRetryableStatus(code int) bool {
	return code == http.StatusBadGateway || code == http.StatusServiceUnavailable || code == http.StatusGatewayTimeout
}

func singleJoiningSlash(a, b string) string {
	aslash := strings.HasSuffix(a, "/")
	bslash := strings.HasPrefix(b, "/")
	switch {
	case aslash && bslash:
		return a + b[1:]
	case !aslash && !bslash:
		return a + "/" + b
	}
	return a + b
}

func joinQuery(a, b string) string {
	if a == "" || b == "" {
		return a + b
	}
	return a + "&" + b
}
