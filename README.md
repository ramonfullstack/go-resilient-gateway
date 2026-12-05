# Go Resilient Gateway

[![ci](https://github.com/ramonfullstack/go-resilient-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/ramonfullstack/go-resilient-gateway/actions/workflows/ci.yml)

An HTTP gateway in Go that keeps a flaky upstream usable. Standard library only, no dependencies.

**Live demo:** [go-resilient-gateway.vercel.app](https://go-resilient-gateway.vercel.app). Run the retry, circuit breaker and idempotency scenarios in the browser and watch every attempt.

| Concern | What the gateway does |
|---|---|
| Transient failures | Retries 502, 503, 504, connection errors and timeouts with capped exponential backoff and **full jitter** |
| A failing upstream | A **circuit breaker** (closed → open → half-open) fails fast with `503` and `Retry-After` instead of piling on |
| Safe POST retries | **Idempotency keys**: the first response is stored and replayed, so a retried payment or order runs once |
| Noisy clients | Per-client **token bucket** rate limiting with `429` and `Retry-After` |
| Slow upstream | A timeout per attempt, plus server read and write timeouts sized from the retry budget |
| Operations | `/healthz`, `/readyz` (fails while draining), Prometheus `/metrics`, JSON logs, `X-Request-ID` propagation, graceful shutdown |

## Architecture

```mermaid
flowchart LR
    C[Client] --> RID[Request ID] --> LOG[Access log + metrics] --> RL[Rate limit] --> IDEM[Idempotency] --> FWD[Forwarder]
    FWD -->|attempt| CB{Circuit breaker}
    CB -->|closed / half-open probe| UP[(Upstream)]
    CB -->|open| FAST[503 fast]
    UP -->|502/503/504, timeout| RETRY[Backoff + jitter] --> CB
```

```
cmd/gateway         the gateway binary (graceful shutdown on SIGTERM)
cmd/flaky-upstream  an unreliable upstream for local testing
cmd/demo-server     serves the live demo locally
api/simulate.go     the Vercel Go function behind the live demo
demo/               scripted scenarios on a virtual clock (public, so the Vercel function can import it)
internal/
  breaker           consecutive-failure circuit breaker with generations
  retry             retry policy: capped exponential backoff, full jitter
  idempotency       Idempotency-Key store and middleware
  ratelimit         per-client token bucket
  proxy             forwarder: per-attempt timeout, retry classification
  metrics           Prometheus text-format registry (counters, gauges, histograms)
  server            wiring, health, readiness, request ID, access log
```

## Design decisions

- **Only safe requests are retried.** GET, HEAD, OPTIONS, PUT and DELETE are retried; POST and PATCH only when the client sends an `Idempotency-Key`. A `500` is not retried: it is usually a bug that fails the same way again.
- **Full jitter, not plain exponential backoff.** Each retry waits a random time in `[0, min(maxDelay, base·2ⁿ))`. Without jitter, every client that failed at the same moment retries at the same moment too.
- **The breaker counts what reflects upstream health.** Client cancellations and oversized responses are reported as `Ignore`. Each transition bumps a generation, so a slow call admitted before the circuit opened cannot close it later.
- **Idempotency keys are scoped and fingerprinted.** A key is scoped by method and path. Reusing it with a different body returns `422`; a duplicate that arrives while the first is in flight gets `409` with `Retry-After`. `5xx`, `408` and `429` are not stored, so a transient failure stays retryable.
- **Forwarding headers are not trusted for rate limiting.** The limiter keys on the connection's address. A client cannot dodge it by changing `X-Forwarded-For`.
- **Bodies are buffered, with limits.** Buffering lets a request be replayed on retry and a response be inspected before it is sent. `MAX_BODY_BYTES` bounds both directions, and the gateway answers `413` or `502` beyond it.
- **No dependencies.** The metrics registry writes the Prometheus text format directly, which keeps the binary small and the supply chain empty.

## Run it

```bash
make test       # go test -race ./...
make compose    # gateway on :8080 in front of a flaky upstream
```

Or without Docker, in two terminals:

```bash
make upstream   # flaky upstream on :9090 (30% of calls fail)
make run        # gateway on :8080
```

Then try it:

```bash
curl -i localhost:8080/hello                                   # see X-Gateway-Attempts
curl -i -X POST localhost:8080/orders -H 'Idempotency-Key: order-1' -d '{"sku":"A"}'
curl -i -X POST localhost:8080/orders -H 'Idempotency-Key: order-1' -d '{"sku":"A"}'   # Idempotent-Replayed: true
curl -s localhost:8080/metrics | grep gateway_
```

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `UPSTREAM_URL` | required | Absolute http(s) URL of the upstream |
| `LISTEN_ADDR` | `:8080` | Listen address |
| `RETRY_MAX_ATTEMPTS` | `3` | Attempts per request, including the first (1-10) |
| `RETRY_BASE_DELAY` / `RETRY_MAX_DELAY` | `100ms` / `2s` | Backoff ceiling for the first retry, and for any retry |
| `ATTEMPT_TIMEOUT` | `2s` | Timeout for each upstream attempt |
| `BREAKER_FAILURES` | `5` | Consecutive failures that open the circuit |
| `BREAKER_OPEN_TIMEOUT` | `10s` | Time open before a probe is allowed |
| `BREAKER_HALF_OPEN_MAX` | `1` | Concurrent probes in half-open |
| `RATE_LIMIT_RPS` / `RATE_LIMIT_BURST` | `50` / `100` | Token bucket per client IP |
| `IDEMPOTENCY_TTL` / `IDEMPOTENCY_MAX_KEYS` | `24h` / `10000` | How long, and how many, keys are kept |
| `MAX_BODY_BYTES` | `1048576` | Limit for request and response bodies |
| `SHUTDOWN_TIMEOUT` | `15s` | Time to finish in-flight requests on SIGTERM |

Invalid configuration fails at startup, with every problem listed at once.

## Metrics

`gateway_requests_total{method,code}`, `gateway_request_duration_seconds` (histogram), `gateway_upstream_attempts_total{outcome}`, `gateway_rate_limited_total`, `gateway_idempotent_replays_total`, `gateway_circuit_breaker_state`, `gateway_circuit_breaker_transitions_total{to}`.

## About the live demo

Vercel runs Go as serverless functions, which cannot host a long-running gateway. So the demo runs a scripted scenario per request instead. `demo` builds the same gateway that `cmd/gateway` runs and sends requests through it, in process, to an unreliable upstream. Time is virtual: backoff and open-circuit waits advance a clock instead of sleeping, so a 10-second outage replays in milliseconds, and a seed makes every run reproducible.

## Limits and next steps

- The idempotency store and rate limiter are in memory, which fits a single instance. Several replicas would need a shared store, such as Redis with `SET NX` for keys and a sliding-window counter for limits, behind the same interfaces.
- One upstream per gateway. Routing to several upstreams, each with its own breaker, is a natural extension.
- No streaming: bodies are buffered by design (see above), so this is not meant for large downloads or server-sent events.
- OpenTelemetry tracing is not wired in yet; the request ID is propagated so logs can be correlated.

## License

MIT
