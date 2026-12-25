// Command worker runs the asynchronous side: dispatch, offer expiry, recovery
// and location history. Any number of copies may run at once.
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"tomatolive/internal/app"
	"tomatolive/internal/config"
)

func main() {
	log := app.NewLogger("worker")
	if err := run(log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	a, err := app.New(ctx, cfg, log)
	if err != nil {
		return err
	}
	defer a.Close()

	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		for _, v := range a.Ready(r.Context()) {
			if v != "ok" {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
	})
	go func() {
		if err := app.Serve(ctx, ":"+cfg.WorkerPort, mux, func() {}, log); err != nil {
			log.Error("worker health server stopped", "err", err) // dispatch keeps running
		}
	}()
	return a.Worker().Run(ctx)
}
