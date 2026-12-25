// Package tests holds integration tests that run against real PostgreSQL and
// Redis. Every test gets its own schema and Redis key prefix, so all of them
// can run in parallel without seeing each other's data.
package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"tomatolive/internal/app"
	"tomatolive/internal/auth"
	"tomatolive/internal/config"
	"tomatolive/internal/domain"
	"tomatolive/internal/payments"
	"tomatolive/internal/support"
	"tomatolive/internal/tracking"
)

const (
	webhookSecret = "integration-webhook-secret"
	jwtSecret     = "integration-test-secret-0123456789abcdef"
)

var center = domain.Point{Lat: 12.9716, Lng: 77.5946}

// at returns a point km north of the test restaurant.
func at(km float64) domain.Point {
	return domain.Point{Lat: center.Lat + km/111.195, Lng: center.Lng}
}

type env struct {
	t      testing.TB
	ctx    context.Context
	cfg    config.Config
	app    *app.App
	hub    *tracking.Hub
	srv    *httptest.Server
	tokens *auth.Tokens
}

type option func(*config.Config, *support.Provider)

func newEnv(t testing.TB, opts ...option) *env {
	t.Helper()
	dbURL, redisURL := os.Getenv("TEST_DATABASE_URL"), os.Getenv("TEST_REDIS_URL")
	if dbURL == "" || redisURL == "" {
		if os.Getenv("CI") != "" {
			t.Fatal("TEST_DATABASE_URL and TEST_REDIS_URL must be set in CI")
		}
		t.Skip("set TEST_DATABASE_URL and TEST_REDIS_URL to run integration tests")
	}
	if tt, ok := t.(*testing.T); ok {
		tt.Parallel()
	}
	ctx := context.Background()
	schema := "t_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	admin, err := pgx.Connect(ctx, dbURL)
	must(t, err)
	_, err = admin.Exec(ctx, "CREATE SCHEMA "+schema)
	must(t, err)
	t.Cleanup(func() {
		_, _ = admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
		admin.Close(ctx)
	})

	sep := "?"
	if strings.Contains(dbURL, "?") {
		sep = "&"
	}
	cfg := config.Config{
		DatabaseURL: dbURL + sep + "search_path=" + schema, RedisURL: redisURL, RedisPrefix: schema + ":",
		DBMaxConns: 12, JWTSecret: jwtSecret, JWTTTL: time.Hour, EvalHooks: true, MockPayments: true,
		AdminEmail: "admin@example.com", AdminPassword: "admin-password",
		WebhookSecret: webhookSecret, WebhookTolerance: 5 * time.Minute,
		HeartbeatTTL: 60 * time.Second, SilentAfter: 15 * time.Second, OfferTTL: 30 * time.Second, RiderCooldown: 2 * time.Minute,
		DispatchWorkers: 4, RedisPoolSize: 14, SchedulerTick: 100 * time.Millisecond, RadiusKM: 5, MaxRadiusKM: 15,
		MaxAttempts: 200, ReclaimIdle: time.Second, Strategy: "nearest", BatchingEnabled: true, AvgSpeedKMH: 20,
		Weights:    config.Weights{Distance: .8, ETA: .1, Workload: .04, Freshness: .02, Acceptance: .02, BatchBonus: .1},
		LLMTimeout: 5 * time.Second, RatePerSecond: 10000, RateBurst: 10000,
	}
	var llm support.Provider
	for _, o := range opts {
		o(&cfg, &llm)
	}
	a, err := app.New(ctx, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	must(t, err)
	h, hub, err := a.API(ctx, llm)
	must(t, err)
	e := &env{t: t, ctx: ctx, cfg: cfg, app: a, hub: hub, srv: httptest.NewServer(h), tokens: auth.NewTokens(jwtSecret, time.Hour)}
	t.Cleanup(func() {
		hub.Close()
		e.srv.Close()
		if keys, err := a.Redis.Keys(ctx, cfg.RedisPrefix+"*").Result(); err == nil && len(keys) > 0 {
			a.Redis.Del(ctx, keys...)
		}
		a.Close()
	})
	return e
}

func offerTTL(d time.Duration) option {
	return func(c *config.Config, _ *support.Provider) { c.OfferTTL = d }
}

// startWorker runs a real worker until the returned stop function is called.
func (e *env) startWorker() (stop func()) {
	ctx, cancel := context.WithCancel(e.ctx)
	done := make(chan struct{})
	go func() { defer close(done); _ = e.app.Worker().Run(ctx) }()
	stop = sync.OnceFunc(func() { cancel(); <-done })
	e.t.Cleanup(stop)
	return stop
}

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// client reuses connections; the default keeps only two per host, and the
// stress test would run the machine out of local ports.
var client = &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 200, IdleConnTimeout: 5 * time.Second}}

type actor struct {
	id    uuid.UUID
	token string
}

type resp struct {
	code int
	body map[string]any
	raw  []byte
	hdr  http.Header
}

func (r resp) str(k string) string { s, _ := r.body[k].(string); return s }
func (r resp) errCode() string {
	m, _ := r.body["error"].(map[string]any)
	s, _ := m["code"].(string)
	return s
}

func (e *env) do(method, path, token string, body any, headers ...string) resp {
	e.t.Helper()
	var rd io.Reader
	switch b := body.(type) {
	case nil:
	case []byte:
		rd = bytes.NewReader(b)
	default:
		j, err := json.Marshal(b)
		must(e.t, err)
		rd = bytes.NewReader(j)
	}
	req, err := http.NewRequest(method, e.srv.URL+path, rd)
	must(e.t, err)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	res, err := client.Do(req)
	if err != nil {
		e.t.Error(err)
		return resp{}
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	r := resp{code: res.StatusCode, raw: raw, hdr: res.Header}
	_ = json.Unmarshal(raw, &r.body)
	return r
}

func (r resp) want(t testing.TB, code int, errCode string) resp {
	t.Helper()
	if r.code != code || r.errCode() != errCode {
		t.Fatalf("got %d %q, want %d %q; body: %s", r.code, r.errCode(), code, errCode, r.raw)
	}
	return r
}

// actors seeds through the real evaluation endpoint.
func (e *env) actors(riders, restaurants, customers, capacity int) (rs, rest, cust []actor) {
	e.t.Helper()
	r := e.do("POST", "/api/eval/actors", "", map[string]any{"riders": riders, "restaurants": restaurants,
		"customers": customers, "near": center, "rider_capacity": capacity}).want(e.t, 201, "")
	var out struct {
		Riders, Restaurants, Customers []struct {
			ID    uuid.UUID
			Token string
		}
	}
	must(e.t, json.Unmarshal(r.raw, &out))
	for _, a := range out.Riders {
		rs = append(rs, actor{a.ID, a.Token})
	}
	for _, a := range out.Restaurants {
		rest = append(rest, actor{a.ID, a.Token})
	}
	for _, a := range out.Customers {
		cust = append(cust, actor{a.ID, a.Token})
	}
	return
}

// kitchen gives one restaurant exactly at the centre and one customer.
func (e *env) kitchen() (rest, cust actor) {
	e.t.Helper()
	_, rs, cs := e.actors(0, 1, 1, 1)
	e.exec(`UPDATE restaurants SET lat = $2, lng = $3 WHERE id = $1`, rs[0].id, center.Lat, center.Lng)
	return rs[0], cs[0]
}

// riderAt creates an online rider at a given distance from the kitchen.
func (e *env) riderAt(km float64, capacity int) actor {
	e.t.Helper()
	rs, _, _ := e.actors(1, 0, 0, capacity)
	e.ping(rs[0], at(km))
	return rs[0]
}

func (e *env) ping(r actor, p domain.Point) {
	e.t.Helper()
	e.do("POST", "/api/riders/"+r.id.String()+"/location", r.token, p).want(e.t, 200, "")
}

func (e *env) exec(sql string, args ...any) {
	e.t.Helper()
	_, err := e.app.DB.Exec(e.ctx, sql, args...)
	must(e.t, err)
}

func (e *env) count(sql string, args ...any) (n int) {
	e.t.Helper()
	must(e.t, e.app.DB.QueryRow(e.ctx, sql, args...).Scan(&n))
	return n
}

func orderBody(rest actor) map[string]any {
	return map[string]any{"restaurant_id": rest.id, "items": []any{
		map[string]any{"name": "Dosa", "quantity": 2, "price": 200}, map[string]any{"name": "Chai", "quantity": 1, "price": 100}}}
}

func (e *env) order(rest, cust actor) string {
	e.t.Helper()
	return e.do("POST", "/api/orders", cust.token, orderBody(rest), "Idempotency-Key", uuid.NewString()).want(e.t, 201, "").str("id")
}

func webhookBody(eventID, orderID string, amount any) []byte {
	return fmt.Appendf(nil, `{"id":%q,"type":"payment.succeeded","data":{"order_id":%q,"amount":%v}}`, eventID, orderID, amount)
}

func (e *env) webhook(body []byte, sig string) resp {
	e.t.Helper()
	return e.do("POST", "/api/payments/webhook", "", body, "X-Signature", sig)
}

func sign(body []byte) string { return payments.Sign([]byte(webhookSecret), time.Now(), body) }

func (e *env) pay(orderID string) {
	e.t.Helper()
	b := webhookBody("evt_"+uuid.NewString(), orderID, 500)
	e.webhook(b, sign(b)).want(e.t, 200, "")
}

func (e *env) status(a actor, orderID, status string) resp {
	e.t.Helper()
	return e.do("POST", "/api/orders/"+orderID+"/status", a.token, map[string]any{"status": status})
}

// readyOrder drives an order through the real API up to READY.
func (e *env) readyOrder(rest, cust actor) string {
	e.t.Helper()
	id := e.order(rest, cust)
	e.pay(id)
	e.status(rest, id, "ACCEPTED").want(e.t, 200, "")
	e.status(rest, id, "READY").want(e.t, 200, "")
	return id
}

type offer struct {
	OfferID string `json:"offer_id"`
	OrderID string `json:"order_id"`
}

func (e *env) offers(r actor) []offer {
	e.t.Helper()
	var out struct{ Offers []offer }
	must(e.t, json.Unmarshal(e.do("GET", "/api/riders/"+r.id.String()+"/offers", r.token, nil).want(e.t, 200, "").raw, &out))
	return out.Offers
}

func (e *env) accept(r actor, offerID string) resp {
	return e.do("POST", "/api/riders/"+r.id.String()+"/offers/"+offerID+"/accept", r.token, nil)
}

func (e *env) process(orderID string) string {
	e.t.Helper()
	out, err := e.app.Engine.Process(e.ctx, uuid.MustParse(orderID))
	must(e.t, err)
	return string(out)
}

func eventually(t testing.TB, d time.Duration, what string, f func() bool) {
	t.Helper()
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if f() {
			return
		}
	}
	t.Fatalf("timed out after %s waiting for %s", d, what)
}

func (e *env) adminToken() string {
	e.t.Helper()
	return e.do("POST", "/api/auth/login", "", map[string]string{"email": "admin@example.com", "password": "admin-password"}).
		want(e.t, 200, "").str("token")
}

// checkInvariants asks the integrity endpoint, which recounts from source rows.
func (e *env) checkInvariants() {
	e.t.Helper()
	r := e.do("GET", "/api/admin/integrity", e.adminToken(), nil).want(e.t, 200, "")
	if r.body["healthy"] != true {
		e.t.Fatalf("invariants violated: %s", r.raw)
	}
}
