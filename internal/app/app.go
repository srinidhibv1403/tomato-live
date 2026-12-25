// Package app wires the modules together. The API and the worker are separate
// processes that share this wiring.
package app

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"

	"tomatolive/internal/accounts"
	"tomatolive/internal/analytics"
	"tomatolive/internal/auth"
	"tomatolive/internal/config"
	"tomatolive/internal/dispatch"
	"tomatolive/internal/evalhooks"
	"tomatolive/internal/events"
	"tomatolive/internal/httpapi"
	"tomatolive/internal/orders"
	"tomatolive/internal/payments"
	"tomatolive/internal/platform"
	"tomatolive/internal/riders"
	"tomatolive/internal/support"
	"tomatolive/internal/tracking"
)

type App struct {
	Cfg       config.Config
	Log       *slog.Logger
	DB        *pgxpool.Pool
	Redis     *redis.Client
	Locations *riders.LocationStore
	Queue     *dispatch.Queue
	Engine    *dispatch.Engine
	Notifier  events.Notifier
}

// NewLogger writes structured JSON logs to stdout.
func NewLogger(service string) *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", service)
}

// New connects to PostgreSQL, applies pending migrations and prepares Redis.
func New(ctx context.Context, cfg config.Config, log *slog.Logger) (*App, error) {
	db, err := platform.OpenDB(ctx, cfg.DatabaseURL, cfg.DBMaxConns)
	if err != nil {
		return nil, err
	}
	if err := platform.Migrate(ctx, db); err != nil {
		db.Close()
		return nil, err
	}
	// Every blocked XREADGROUP holds a connection, hence the extra room.
	rdb, err := platform.OpenRedis(cfg.RedisURL, cfg.DispatchWorkers+30)
	if err != nil {
		db.Close()
		return nil, err
	}
	// Not fatal: everything that does not need Redis can already be served, and
	// /readyz stays 503 until Redis answers.
	ping, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := rdb.Ping(ping).Err(); err != nil {
		log.Warn("starting without Redis", "err", err)
	}
	a := &App{Cfg: cfg, Log: log, DB: db, Redis: rdb}
	a.Notifier = events.Notifier{Redis: rdb, Prefix: cfg.RedisPrefix, Log: log}
	a.Locations = riders.NewLocationStore(rdb, cfg.RedisPrefix, cfg.HeartbeatTTL)
	a.Queue = dispatch.NewQueue(rdb, cfg.RedisPrefix)
	a.Engine = dispatch.NewEngine(db, a.Locations, a.Notifier, cfg, log)
	return a, nil
}

func (a *App) Close() {
	a.Redis.Close()
	a.DB.Close()
}

func (a *App) Worker() *dispatch.Worker {
	return dispatch.NewWorker(a.DB, a.Redis, a.Engine, a.Queue, a.Locations, a.Cfg, a.Log)
}

// API builds the HTTP router and the SSE hub, which the caller must close.
// provider may be nil, in which case support answers are rule-based.
func (a *App) API(ctx context.Context, provider support.Provider) (chi.Router, *tracking.Hub, error) {
	acc := accounts.NewService(a.DB)
	if err := acc.EnsureAdmin(ctx, a.Cfg.AdminEmail, a.Cfg.AdminPassword); err != nil {
		return nil, nil, err
	}
	hub := tracking.NewHub(a.Redis, a.Cfg.RedisPrefix, a.Log)
	eta := tracking.NewEstimator(a.DB, a.Locations, a.Cfg.AvgSpeedKMH, a.Cfg.SilentAfter)
	ord := orders.NewService(a.DB, a.Notifier, a.Queue, a.Log)
	reports := analytics.NewService(a.DB, a.Locations, a.Queue, a.Cfg.AvgSpeedKMH)
	tokens := auth.NewTokens(a.Cfg.JWTSecret, a.Cfg.JWTTTL)
	health := func(ctx context.Context) (dispatch.Health, error) {
		return dispatch.ReadHealth(ctx, a.DB, a.Redis, a.Queue, a.Cfg.RedisPrefix)
	}
	state := prometheus.NewRegistry() // per App, because it reads this App's stores
	state.MustRegister(dispatch.NewCollector(a.DB, a.Locations, health, a.Log))
	return httpapi.New(httpapi.Deps{
		Tokens: tokens, Accounts: acc, Orders: ord,
		Payments:     payments.NewService(a.DB, a.Notifier, a.Cfg.WebhookSecret, a.Cfg.WebhookTolerance, a.Log),
		Locations:    a.Locations,
		Offers:       riders.NewOffers(a.DB, a.Notifier, a.Queue),
		Engine:       a.Engine,
		Tracker:      tracking.NewTracker(a.DB, hub, eta),
		Support:      support.NewService(a.DB, ord, eta, reports, provider, a.Cfg.LLMTimeout, a.Log),
		Analytics:    reports,
		Eval:         evalhooks.NewService(a.DB, a.Locations, tokens),
		Ready:        a.Ready,
		WorkerHealth: health,
		Metrics:      promhttp.HandlerFor(prometheus.Gatherers{prometheus.DefaultGatherer, state}, promhttp.HandlerOpts{}),
	}, a.Cfg, a.Log), hub, nil
}

func (a *App) Ready(ctx context.Context) map[string]string {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	check := func(err error) string {
		if err != nil {
			a.Log.Error("readiness check failed", "err", err)
			return "unavailable"
		}
		return "ok"
	}
	return map[string]string{"postgres": check(a.DB.Ping(ctx)), "redis": check(a.Redis.Ping(ctx).Err())}
}

// Serve runs an HTTP server until ctx is cancelled and then drains it.
// onStop runs first so that open SSE streams end and do not block the drain.
func Serve(ctx context.Context, addr string, h http.Handler, onStop func(), log *slog.Logger) error {
	srv := &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second,
		WriteTimeout: 60 * time.Second, IdleTimeout: 120 * time.Second}
	failed := make(chan error, 1)
	go func() { failed <- srv.ListenAndServe() }()
	log.Info("listening", "addr", addr)
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	log.Info("shutting down")
	onStop()
	stop, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := srv.Shutdown(stop); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
