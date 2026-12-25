// Package httpapi translates HTTP to service calls. It holds no business rules.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
	"golang.org/x/time/rate"

	"tomatolive/internal/auth"
	"tomatolive/internal/domain"
	"tomatolive/internal/platform"
)

type ctxKey int

const (
	requestIDKey ctxKey = iota
	tokenExpiryKey
)

func requestID(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey).(string)
	return id
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// fail writes the single error format. Unknown errors are logged with the
// request id and hidden from the client.
func (a *API) fail(w http.ResponseWriter, r *http.Request, err error) {
	e, ok := domain.As(err)
	switch {
	case ok:
	case errors.Is(err, context.Canceled):
		return // the client is gone
	case errors.Is(err, context.DeadlineExceeded):
		e = domain.E(503, "TIMEOUT", "The request took too long. Please retry.")
	default:
		e = domain.E(500, "INTERNAL_ERROR", "Something went wrong on our side.")
	}
	if e.Status >= 500 {
		a.log.Error("request failed", "request_id", requestID(r.Context()), "err", err)
	}
	if e.Status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", "2")
	}
	writeJSON(w, e.Status, map[string]any{"error": map[string]string{
		"code": e.Code, "message": e.Message, "request_id": requestID(r.Context())}})
}

// Every rider sends these several times in a few seconds. One log line for each
// would cost more than the useful part of the request, so only slow or failed
// ones are logged. The metrics count all of them.
var polled = map[string]bool{"GET /api/riders/{id}/offers": true, "POST /api/riders/{id}/location": true}

const slowPoll = 250 * time.Millisecond

// observe adds the request id, panic recovery, access log and metrics.
func (a *API) observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-ID")
		if _, err := uuid.Parse(id); err != nil { // never log arbitrary client text as an id
			id = uuid.NewString()
		}
		w.Header().Set("X-Request-ID", id)
		w.Header().Set("X-Content-Type-Options", "nosniff")
		r = r.WithContext(context.WithValue(r.Context(), requestIDKey, id))
		ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
		start := time.Now()
		defer func() {
			if p := recover(); p != nil {
				if p == http.ErrAbortHandler {
					panic(p)
				}
				a.log.Error("panic", "request_id", id, "panic", p, "stack", string(debug.Stack()))
				if ww.Status() == 0 {
					a.fail(ww, r, errors.New("panic"))
				}
			}
			route := chi.RouteContext(r.Context()).RoutePattern()
			took := time.Since(start)
			if ww.Header().Get("Content-Type") != "text/event-stream" {
				platform.HTTPDuration.WithLabelValues(r.Method, route, strconv.Itoa(ww.Status())).Observe(took.Seconds())
			}
			if ww.Status() == http.StatusOK && took < slowPoll && polled[r.Method+" "+route] {
				return
			}
			// Path only: query strings may carry an SSE access token.
			a.log.Info("http", "request_id", id, "method", r.Method, "path", r.URL.Path, "status", ww.Status(),
				"ms", took.Milliseconds(), "actor", auth.ActorFrom(r.Context()).ID)
		}()
		next.ServeHTTP(ww, r)
	})
}

func timeout(d time.Duration) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx, cancel := context.WithTimeout(r.Context(), d)
			defer cancel()
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// authenticate requires a valid JWT and one of the given roles (any, if none
// given), then applies the caller's rate limit.
func (a *API) authenticate(roles ...domain.Role) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			scheme, raw, _ := strings.Cut(r.Header.Get("Authorization"), " ")
			if !strings.EqualFold(scheme, "Bearer") {
				raw = ""
			}
			// Browsers' EventSource cannot set headers, so GET streams may pass the token in the query.
			if raw == "" && r.Method == http.MethodGet && (strings.HasSuffix(r.URL.Path, "/track") || strings.HasSuffix(r.URL.Path, "/stream")) {
				raw = r.URL.Query().Get("access_token")
			}
			actor, exp, err := a.Tokens.Verify(raw)
			if err != nil {
				w.Header().Set("WWW-Authenticate", "Bearer")
				a.fail(w, r, domain.ErrUnauthorized)
				return
			}
			allowed := len(roles) == 0
			for _, role := range roles {
				allowed = allowed || role == actor.Role
			}
			if !allowed {
				a.fail(w, r, domain.ErrForbidden)
				return
			}
			if !a.actorLimit.allow(actor.ID.String()) {
				a.tooMany(w, r)
				return
			}
			ctx := context.WithValue(auth.WithActor(r.Context(), actor), tokenExpiryKey, exp)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func (a *API) tooMany(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Retry-After", "1")
	a.fail(w, r, domain.E(429, "RATE_LIMITED", "Too many requests. Please slow down."))
}

func (a *API) limitByIP(l *limiter) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ip := ""
			if a.cfg.ClientIPHdr != "" {
				first, _, _ := strings.Cut(r.Header.Get(a.cfg.ClientIPHdr), ",")
				ip = strings.TrimSpace(first)
			}
			if ip == "" {
				ip, _, _ = net.SplitHostPort(r.RemoteAddr)
			}
			if !l.allow(ip) {
				a.tooMany(w, r)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// limiter is a per-key token bucket held in process memory. With N API
// instances the effective limit is N times higher, which is acceptable for
// abuse protection and avoids a Redis round trip on every request.
type limiter struct {
	mu    sync.Mutex
	rps   rate.Limit
	burst int
	keys  map[string]*bucket
	swept time.Time
}

type bucket struct {
	l    *rate.Limiter
	seen time.Time
}

func newLimiter(rps float64, burst int) *limiter {
	return &limiter{rps: rate.Limit(rps), burst: burst, keys: map[string]*bucket{}, swept: time.Now()}
}

func (l *limiter) allow(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	if now.Sub(l.swept) > time.Minute { // forget idle keys so memory stays bounded
		for k, b := range l.keys {
			if now.Sub(b.seen) > 5*time.Minute {
				delete(l.keys, k)
			}
		}
		l.swept = now
	}
	b := l.keys[key]
	if b == nil {
		b = &bucket{l: rate.NewLimiter(l.rps, l.burst)}
		l.keys[key] = b
	}
	b.seen = now
	return b.l.Allow()
}

func newLogger(l *slog.Logger) *slog.Logger { return l.With("component", "http") }
