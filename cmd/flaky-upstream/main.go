// Command flaky-upstream is a deliberately unreliable service for trying
// the gateway locally. It fails a share of requests with 503 and adds
// latency.
//
//	FAIL_RATE   share of requests that fail, 0..1 (default 0.3)
//	LATENCY     delay added to every request (default 50ms)
//	LISTEN_ADDR address to listen on (default :9090)
package main

import (
	"encoding/json"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"sync/atomic"
	"time"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	failRate := envFloat("FAIL_RATE", 0.3)
	latency := envDuration("LATENCY", 50*time.Millisecond)
	addr := os.Getenv("LISTEN_ADDR")
	if addr == "" {
		addr = ":9090"
	}

	var orders atomic.Int64
	mux := http.NewServeMux()

	flaky := func(h http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-time.After(latency):
			case <-r.Context().Done():
				return
			}
			if rand.Float64() < failRate {
				writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "upstream temporarily unavailable"})
				return
			}
			h(w, r)
		}
	}

	mux.HandleFunc("GET /hello", flaky(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"message": "hello from the flaky upstream"})
	}))
	mux.HandleFunc("POST /orders", flaky(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusCreated, map[string]int64{"id": orders.Add(1)})
	}))
	mux.HandleFunc("GET /orders/count", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]int64{"count": orders.Load()})
	})
	mux.HandleFunc("GET /slow", func(w http.ResponseWriter, r *http.Request) {
		ms, _ := strconv.Atoi(r.URL.Query().Get("ms"))
		d := min(time.Duration(ms)*time.Millisecond, 30*time.Second)
		select {
		case <-time.After(d):
			writeJSON(w, http.StatusOK, map[string]int64{"slept_ms": d.Milliseconds()})
		case <-r.Context().Done():
		}
	})

	logger.Info("flaky upstream listening", "addr", addr, "fail_rate", failRate, "latency", latency.String())
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	if err := srv.ListenAndServe(); err != nil {
		logger.Error("stopped", "error", err.Error())
		os.Exit(1)
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func envFloat(name string, def float64) float64 {
	if v, err := strconv.ParseFloat(os.Getenv(name), 64); err == nil {
		return v
	}
	return def
}

func envDuration(name string, def time.Duration) time.Duration {
	if v, err := time.ParseDuration(os.Getenv(name)); err == nil {
		return v
	}
	return def
}
