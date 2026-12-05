package config

import (
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestDefaults(t *testing.T) {
	c, err := FromEnv(env(map[string]string{"UPSTREAM_URL": "http://localhost:9090"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.ListenAddr != ":8080" || c.RetryMaxAttempts != 3 || c.UpstreamURL.Host != "localhost:9090" {
		t.Fatalf("unexpected defaults: %+v", c)
	}
	// 3 attempts * 2s + 2 backoffs * 2s + 5s slack
	if got := c.WriteTimeout(); got != 15*time.Second {
		t.Fatalf("WriteTimeout = %v, want 15s", got)
	}
}

func TestOverrides(t *testing.T) {
	c, err := FromEnv(env(map[string]string{
		"UPSTREAM_URL":       "https://api.example.com/v1",
		"RATE_LIMIT_RPS":     "2.5",
		"RETRY_MAX_ATTEMPTS": "5",
		"ATTEMPT_TIMEOUT":    "750ms",
		"MAX_BODY_BYTES":     "2048",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if c.RateLimitRPS != 2.5 || c.RetryMaxAttempts != 5 || c.AttemptTimeout != 750*time.Millisecond || c.MaxBodyBytes != 2048 {
		t.Fatalf("overrides not applied: %+v", c)
	}
}

func TestReportsEveryProblemAtOnce(t *testing.T) {
	_, err := FromEnv(env(map[string]string{
		"UPSTREAM_URL":       "ftp://nope",
		"RATE_LIMIT_RPS":     "fast",
		"RETRY_MAX_ATTEMPTS": "0",
		"ATTEMPT_TIMEOUT":    "soon",
	}))
	if err == nil {
		t.Fatal("expected errors")
	}
	for _, want := range []string{"UPSTREAM_URL", "RATE_LIMIT_RPS must be a number", "RETRY_MAX_ATTEMPTS", "ATTEMPT_TIMEOUT"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q does not mention %s", err, want)
		}
	}
}

func TestUpstreamIsRequired(t *testing.T) {
	if _, err := FromEnv(env(nil)); err == nil || !strings.Contains(err.Error(), "UPSTREAM_URL is required") {
		t.Fatalf("err = %v", err)
	}
}
