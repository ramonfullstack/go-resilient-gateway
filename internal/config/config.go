// Package config reads the gateway configuration from environment variables.
package config

import (
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"time"
)

// Config is the gateway configuration.
type Config struct {
	ListenAddr         string
	UpstreamURL        *url.URL
	RateLimitRPS       float64
	RateLimitBurst     int
	RetryMaxAttempts   int
	RetryBaseDelay     time.Duration
	RetryMaxDelay      time.Duration
	AttemptTimeout     time.Duration
	BreakerFailures    int
	BreakerOpenTimeout time.Duration
	BreakerHalfOpenMax int
	IdempotencyTTL     time.Duration
	IdempotencyMaxKeys int
	MaxBodyBytes       int64
	ShutdownTimeout    time.Duration
}

// Defaults returns the configuration used when no variable is set (except
// UpstreamURL, which has no default).
func Defaults() Config {
	return Config{
		ListenAddr:         ":8080",
		RateLimitRPS:       50,
		RateLimitBurst:     100,
		RetryMaxAttempts:   3,
		RetryBaseDelay:     100 * time.Millisecond,
		RetryMaxDelay:      2 * time.Second,
		AttemptTimeout:     2 * time.Second,
		BreakerFailures:    5,
		BreakerOpenTimeout: 10 * time.Second,
		BreakerHalfOpenMax: 1,
		IdempotencyTTL:     24 * time.Hour,
		IdempotencyMaxKeys: 10_000,
		MaxBodyBytes:       1 << 20,
		ShutdownTimeout:    15 * time.Second,
	}
}

// WriteTimeout is the longest a request can legitimately take: every
// attempt timing out plus the largest backoff between them, plus slack.
func (c Config) WriteTimeout() time.Duration {
	n := time.Duration(c.RetryMaxAttempts)
	return n*c.AttemptTimeout + (n-1)*c.RetryMaxDelay + 5*time.Second
}

// FromEnv builds a Config from getenv (usually os.Getenv) and reports
// every invalid variable at once.
func FromEnv(getenv func(string) string) (Config, error) {
	c := Defaults()
	p := parser{getenv: getenv}

	p.str("LISTEN_ADDR", &c.ListenAddr)
	p.float("RATE_LIMIT_RPS", &c.RateLimitRPS)
	p.int("RATE_LIMIT_BURST", &c.RateLimitBurst)
	p.int("RETRY_MAX_ATTEMPTS", &c.RetryMaxAttempts)
	p.dur("RETRY_BASE_DELAY", &c.RetryBaseDelay)
	p.dur("RETRY_MAX_DELAY", &c.RetryMaxDelay)
	p.dur("ATTEMPT_TIMEOUT", &c.AttemptTimeout)
	p.int("BREAKER_FAILURES", &c.BreakerFailures)
	p.dur("BREAKER_OPEN_TIMEOUT", &c.BreakerOpenTimeout)
	p.int("BREAKER_HALF_OPEN_MAX", &c.BreakerHalfOpenMax)
	p.dur("IDEMPOTENCY_TTL", &c.IdempotencyTTL)
	p.int("IDEMPOTENCY_MAX_KEYS", &c.IdempotencyMaxKeys)
	var maxBody int
	maxBody = int(c.MaxBodyBytes)
	p.int("MAX_BODY_BYTES", &maxBody)
	c.MaxBodyBytes = int64(maxBody)
	p.dur("SHUTDOWN_TIMEOUT", &c.ShutdownTimeout)

	if raw := getenv("UPSTREAM_URL"); raw == "" {
		p.fail("UPSTREAM_URL is required")
	} else if u, err := url.Parse(raw); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		p.fail("UPSTREAM_URL must be an absolute http or https URL")
	} else {
		c.UpstreamURL = u
	}

	p.check(c.RateLimitRPS > 0, "RATE_LIMIT_RPS must be > 0")
	p.check(c.RateLimitBurst >= 1, "RATE_LIMIT_BURST must be >= 1")
	p.check(c.RetryMaxAttempts >= 1 && c.RetryMaxAttempts <= 10, "RETRY_MAX_ATTEMPTS must be between 1 and 10")
	p.check(c.RetryBaseDelay > 0 && c.RetryBaseDelay <= c.RetryMaxDelay, "RETRY_BASE_DELAY must be > 0 and <= RETRY_MAX_DELAY")
	p.check(c.AttemptTimeout > 0, "ATTEMPT_TIMEOUT must be > 0")
	p.check(c.BreakerFailures >= 1, "BREAKER_FAILURES must be >= 1")
	p.check(c.BreakerOpenTimeout > 0, "BREAKER_OPEN_TIMEOUT must be > 0")
	p.check(c.BreakerHalfOpenMax >= 1, "BREAKER_HALF_OPEN_MAX must be >= 1")
	p.check(c.IdempotencyTTL > 0, "IDEMPOTENCY_TTL must be > 0")
	p.check(c.IdempotencyMaxKeys >= 1, "IDEMPOTENCY_MAX_KEYS must be >= 1")
	p.check(c.MaxBodyBytes >= 1, "MAX_BODY_BYTES must be >= 1")
	p.check(c.ShutdownTimeout > 0, "SHUTDOWN_TIMEOUT must be > 0")

	return c, errors.Join(p.errs...)
}

type parser struct {
	getenv func(string) string
	errs   []error
}

func (p *parser) fail(msg string) { p.errs = append(p.errs, errors.New(msg)) }
func (p *parser) check(ok bool, msg string) {
	if !ok {
		p.fail(msg)
	}
}
func (p *parser) str(name string, dst *string) {
	if v := p.getenv(name); v != "" {
		*dst = v
	}
}

func (p *parser) int(name string, dst *int) {
	if v := p.getenv(name); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			p.fail(fmt.Sprintf("%s must be an integer", name))
			return
		}
		*dst = n
	}
}

func (p *parser) float(name string, dst *float64) {
	if v := p.getenv(name); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			p.fail(fmt.Sprintf("%s must be a number", name))
			return
		}
		*dst = f
	}
}

func (p *parser) dur(name string, dst *time.Duration) {
	if v := p.getenv(name); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			p.fail(fmt.Sprintf("%s must be a duration such as 250ms or 2s", name))
			return
		}
		*dst = d
	}
}
