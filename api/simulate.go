// Package handler is the Vercel Go function behind the live demo.
// GET /api/simulate?scenario=retries|breaker|idempotency&failRate=0.4&requests=12&seed=7
package handler

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"

	"github.com/ramonfullstack/go-resilient-gateway/internal/demo"
)

// Handler runs one demo scenario and returns its timeline as JSON.
func Handler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")

	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeErr(w, http.StatusMethodNotAllowed, "use GET")
		return
	}

	q := r.URL.Query()
	p := demo.Params{Scenario: q.Get("scenario")}
	var err error
	if v := q.Get("failRate"); v != "" {
		if p.FailRate, err = strconv.ParseFloat(v, 64); err != nil {
			writeErr(w, http.StatusBadRequest, "failRate must be a number between 0 and 0.9")
			return
		}
	}
	if v := q.Get("requests"); v != "" {
		if p.Requests, err = strconv.Atoi(v); err != nil {
			writeErr(w, http.StatusBadRequest, "requests must be an integer between 1 and 30")
			return
		}
	}
	if v := q.Get("seed"); v != "" {
		if p.Seed, err = strconv.ParseUint(v, 10, 64); err != nil {
			writeErr(w, http.StatusBadRequest, "seed must be a positive integer")
			return
		}
	}

	res, err := demo.Run(p)
	if errors.Is(err, demo.ErrUnknownScenario) {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "demo failed")
		return
	}
	_ = json.NewEncoder(w).Encode(res)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
