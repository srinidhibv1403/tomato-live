package httpapi

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"tomatolive/api"
	"tomatolive/internal/accounts"
	"tomatolive/internal/analytics"
	"tomatolive/internal/auth"
	"tomatolive/internal/config"
	"tomatolive/internal/dispatch"
	"tomatolive/internal/domain"
	"tomatolive/internal/evalhooks"
	"tomatolive/internal/orders"
	"tomatolive/internal/payments"
	"tomatolive/internal/riders"
	"tomatolive/internal/support"
	"tomatolive/internal/tracking"
)

// Deps are the services the HTTP layer exposes.
type Deps struct {
	Tokens       *auth.Tokens
	Accounts     *accounts.Service
	Orders       *orders.Service
	Payments     *payments.Service
	Locations    *riders.LocationStore
	Offers       *riders.Offers
	Engine       *dispatch.Engine
	Tracker      *tracking.Tracker
	Support      *support.Service
	Analytics    *analytics.Service
	Eval         *evalhooks.Service
	WorkerHealth func(context.Context) (dispatch.Health, error)
	Ready        func(context.Context) map[string]string // dependency name -> "ok" or a problem
}

type API struct {
	Deps
	cfg        config.Config
	log        *slog.Logger
	actorLimit *limiter
	ipLimit    *limiter
	authLimit  *limiter
}

const (
	requestTimeout = 15 * time.Second
	maxBody        = 1 << 20
)

// New builds the router.
func New(d Deps, cfg config.Config, log *slog.Logger) chi.Router {
	a := &API{Deps: d, cfg: cfg, log: newLogger(log),
		actorLimit: newLimiter(cfg.RatePerSecond, cfg.RateBurst),
		ipLimit:    newLimiter(cfg.RatePerSecond, cfg.RateBurst),
		authLimit:  newLimiter(5, 30), // bcrypt is expensive and passwords are guessable
	}
	const (
		customer   = domain.RoleCustomer
		restaurant = domain.RoleRestaurant
		rider      = domain.RoleRider
		admin      = domain.RoleAdmin
	)
	r := chi.NewRouter()
	r.Use(a.observe)
	r.Use(middleware.GetHead) // uptime monitors often send HEAD
	r.NotFound(func(w http.ResponseWriter, r *http.Request) {
		a.fail(w, r, domain.E(404, "NOT_FOUND", "No such endpoint."))
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
		a.fail(w, r, domain.E(405, "METHOD_NOT_ALLOWED", "Method not allowed."))
	})

	// Long-lived or slow routes manage their own deadlines.
	r.With(a.authenticate()).Get("/api/orders/{id}/track", a.track)
	r.With(a.authenticate(rider)).Get("/api/riders/{id}/offers/stream", a.streamOffers)
	r.With(a.authenticate()).Post("/api/support/ask", a.ask)

	r.Group(func(r chi.Router) {
		r.Use(timeout(requestTimeout))

		r.Get("/", func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/docs", http.StatusFound) })
		r.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, map[string]string{"status": "ok"}) })
		r.Get("/readyz", a.ready)
		r.With(a.limitByIP(a.ipLimit)).Get("/workerz", a.workerz)
		r.Method(http.MethodGet, "/metrics", promhttp.Handler())
		r.Get("/openapi.yaml", serveStatic("application/yaml", api.Spec))
		r.Get("/docs", serveStatic("text/html; charset=utf-8", api.DocsHTML))

		// Authenticated by HMAC signature, not by JWT.
		r.Post("/api/payments/webhook", a.webhook)

		r.With(a.limitByIP(a.authLimit)).Post("/api/auth/register", a.register)
		r.With(a.limitByIP(a.authLimit)).Post("/api/auth/login", a.login)
		if cfg.EvalHooks {
			r.With(a.limitByIP(a.ipLimit)).Post("/api/eval/actors", a.evalActors)
		}

		r.With(a.limitByIP(a.ipLimit)).Get("/api/restaurants", a.listRestaurants)
		r.With(a.limitByIP(a.ipLimit)).Get("/api/restaurants/{id}/menu", a.getMenu)
		r.With(a.authenticate(restaurant)).Put("/api/restaurants/{id}/menu", a.putMenuItem)

		r.With(a.authenticate(customer)).Post("/api/orders", a.createOrder)
		r.With(a.authenticate()).Get("/api/orders", a.listOrders)
		r.With(a.authenticate()).Get("/api/orders/{id}", a.getOrder)
		r.With(a.authenticate()).Post("/api/orders/{id}/status", a.setStatus)
		if cfg.MockPayments {
			r.With(a.authenticate(customer)).Post("/api/payments/mock/{id}", a.mockPay)
		}

		r.With(a.authenticate(rider)).Post("/api/riders/{id}/location", a.postLocation)
		r.With(a.authenticate(rider)).Get("/api/riders/{id}/offers", a.listOffers)
		r.With(a.authenticate(rider)).Post("/api/riders/{id}/offers/{offerId}/accept", a.acceptOffer)
		r.With(a.authenticate(rider)).Post("/api/riders/{id}/offers/{offerId}/reject", a.rejectOffer)

		r.Route("/api/admin", func(r chi.Router) {
			r.Use(a.authenticate(admin))
			r.Get("/analytics/overview", report(a, a.Analytics.Overview))
			r.Get("/analytics/dispatch", report(a, a.Analytics.Dispatch))
			r.Get("/analytics/delays", report(a, a.Analytics.Delays))
			r.Get("/integrity", a.integrity)
			r.Get("/orders/{id}/dispatch", a.explainDispatch)
			r.Post("/orders/{id}/redispatch", a.redispatch)
		})
	})
	return r
}

func serveStatic(contentType string, b []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", contentType)
		_, _ = w.Write(b)
	}
}
