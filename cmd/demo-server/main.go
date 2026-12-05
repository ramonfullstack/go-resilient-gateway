// Command demo-server serves the live demo locally, the same way Vercel
// does: static files from ./public and the Go function at /api/simulate.
package main

import (
	"log/slog"
	"net/http"
	"os"
	"time"

	handler "github.com/ramonfullstack/go-resilient-gateway/api"
)

func main() {
	addr := os.Getenv("LISTEN_ADDR")
	if addr == "" {
		addr = ":3000"
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/simulate", handler.Handler)
	mux.Handle("/", http.FileServer(http.Dir("public")))

	slog.Info("demo listening", "url", "http://localhost"+addr)
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	if err := srv.ListenAndServe(); err != nil {
		slog.Error("stopped", "error", err.Error())
		os.Exit(1)
	}
}
