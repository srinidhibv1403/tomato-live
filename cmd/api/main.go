// Command api serves the HTTP API.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"tomatolive/internal/app"
	"tomatolive/internal/config"
	"tomatolive/internal/support"
)

func main() {
	log := app.NewLogger("api")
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
	llm, err := support.NewProvider(cfg)
	if err != nil {
		return err
	}
	a, err := app.New(ctx, cfg, log)
	if err != nil {
		return err
	}
	defer a.Close()
	h, hub, err := a.API(ctx, llm)
	if err != nil {
		return err
	}
	defer hub.Close()
	log.Info("configuration", "env", cfg.Env, "eval_hooks", cfg.EvalHooks, "llm", cfg.LLMProvider)
	return app.Serve(ctx, ":"+cfg.Port, h, hub.Close, log)
}
