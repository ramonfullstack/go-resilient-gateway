package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func render(t *testing.T, r *Registry) string {
	t.Helper()
	var b strings.Builder
	if err := r.WriteText(&b); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

func TestCounterVecRendersSortedSeries(t *testing.T) {
	r := NewRegistry()
	c := r.CounterVec("requests_total", "Requests.", "method", "code")
	c.Inc("POST", "201")
	c.Inc("GET", "200")
	c.Add(2, "GET", "200")

	want := "# HELP requests_total Requests.\n# TYPE requests_total counter\n" +
		"requests_total{method=\"GET\",code=\"200\"} 3\n" +
		"requests_total{method=\"POST\",code=\"201\"} 1\n"
	if got := render(t, r); got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}
	if c.Value("GET", "200") != 3 {
		t.Fatal("Value mismatch")
	}
}

func TestUnlabelledCounterStartsAtZero(t *testing.T) {
	r := NewRegistry()
	r.CounterVec("events_total", "Events.")
	if got := render(t, r); !strings.Contains(got, "events_total 0\n") {
		t.Fatalf("missing zero sample:\n%s", got)
	}
}

func TestLabelValuesAreEscaped(t *testing.T) {
	r := NewRegistry()
	r.CounterVec("x_total", "Line one\nline two.", "path").Inc("a\"b\\c\nd")
	got := render(t, r)
	if !strings.Contains(got, `x_total{path="a\"b\\c\nd"} 1`) {
		t.Fatalf("label not escaped:\n%s", got)
	}
	if !strings.Contains(got, `# HELP x_total Line one\nline two.`) {
		t.Fatalf("help not escaped:\n%s", got)
	}
}

func TestWrongLabelCountPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected a panic")
		}
	}()
	NewRegistry().CounterVec("x_total", "X.", "a").Inc()
}

func TestHistogramBucketsAreCumulative(t *testing.T) {
	r := NewRegistry()
	h := r.Histogram("latency_seconds", "Latency.", []float64{1, 0.1})
	h.Observe(0.05)
	h.Observe(0.5)
	h.Observe(5)
	got := render(t, r)
	for _, line := range []string{
		`latency_seconds_bucket{le="0.1"} 1`,
		`latency_seconds_bucket{le="1"} 2`,
		`latency_seconds_bucket{le="+Inf"} 3`,
		`latency_seconds_sum 5.55`,
		`latency_seconds_count 3`,
	} {
		if !strings.Contains(got, line+"\n") {
			t.Fatalf("missing %q in:\n%s", line, got)
		}
	}
}

func TestGaugeAndHandler(t *testing.T) {
	r := NewRegistry()
	r.Gauge("state", "State.").Set(2)
	rec := httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Fatalf("Content-Type = %q", ct)
	}
	if !strings.Contains(rec.Body.String(), "# TYPE state gauge\nstate 2\n") {
		t.Fatalf("body:\n%s", rec.Body.String())
	}
}
