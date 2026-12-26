package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"tomatolive/internal/accounts"
	"tomatolive/internal/auth"
	"tomatolive/internal/domain"
	"tomatolive/internal/evalhooks"
	"tomatolive/internal/orders"
	"tomatolive/internal/platform"
	"tomatolive/internal/riders"
)

// ---- helpers ----

func readBody(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return nil, domain.E(413, "BODY_TOO_LARGE", "The request body is too large.")
	}
	if err != nil {
		return nil, domain.E(400, "BAD_REQUEST", "The request body could not be read.")
	}
	return b, nil
}

func parseJSON(b []byte, dst any) error {
	if err := json.Unmarshal(b, dst); err != nil {
		if typ, ok := errors.AsType[*json.UnmarshalTypeError](err); ok {
			return domain.E(400, "INVALID_JSON", fmt.Sprintf("Field %q has the wrong type.", typ.Field))
		}
		return domain.E(400, "INVALID_JSON", "The request body is not valid JSON for this endpoint.")
	}
	return nil
}

func decode(w http.ResponseWriter, r *http.Request, dst any) error {
	b, err := readBody(w, r)
	if err != nil {
		return err
	}
	return parseJSON(b, dst)
}

func pathID(r *http.Request, name string) (uuid.UUID, error) {
	id, err := uuid.Parse(chi.URLParam(r, name))
	if err != nil {
		return id, domain.E(404, "NOT_FOUND", "The id in the URL is not valid.")
	}
	return id, nil
}

// self returns the path id after checking that it is the caller's own id.
func self(r *http.Request) (uuid.UUID, error) {
	id, err := pathID(r, "id")
	if err == nil && id != auth.ActorFrom(r.Context()).ID {
		err = domain.ErrForbidden
	}
	return id, err
}

// respond finishes a handler: an error envelope, or v as JSON.
func (a *API) respond(w http.ResponseWriter, r *http.Request, status int, v any, err error) {
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, status, v)
}

func (a *API) ready(w http.ResponseWriter, r *http.Request) {
	checks, status := a.Ready(r.Context()), http.StatusOK
	for _, v := range checks {
		if v != "ok" {
			status = http.StatusServiceUnavailable
		}
	}
	writeJSON(w, status, map[string]any{"ready": status == http.StatusOK, "checks": checks})
}

// workerz is separate from readyz on purpose: a stopped worker must alert
// operators, but must not take a healthy API out of the load balancer.
func (a *API) workerz(w http.ResponseWriter, r *http.Request) {
	h, err := a.WorkerHealth(r.Context())
	if err != nil { // PostgreSQL or Redis is down, so nothing is being dispatched
		a.fail(w, r, fmt.Errorf("%w: %w", domain.E(503, "WORKER_STATUS_UNAVAILABLE", "The worker status cannot be determined."), err))
		return
	}
	status := http.StatusOK
	if h.Workers == 0 {
		status = http.StatusServiceUnavailable
	}
	writeJSON(w, status, h)
}

// ---- accounts ----

type session struct {
	ID    uuid.UUID   `json:"id"`
	Role  domain.Role `json:"role"`
	Token string      `json:"token"`
}

func (a *API) session(w http.ResponseWriter, r *http.Request, status int, actor domain.Actor, err error) {
	if err != nil {
		a.fail(w, r, err)
		return
	}
	tok, err := a.Tokens.Issue(actor)
	a.respond(w, r, status, session{actor.ID, actor.Role, tok}, err)
}

func (a *API) register(w http.ResponseWriter, r *http.Request) {
	var in accounts.Registration
	if err := decode(w, r, &in); err != nil {
		a.fail(w, r, err)
		return
	}
	actor, err := a.Accounts.Register(r.Context(), in)
	a.session(w, r, http.StatusCreated, actor, err)
}

func (a *API) login(w http.ResponseWriter, r *http.Request) {
	var in struct{ Email, Password string }
	if err := decode(w, r, &in); err != nil {
		a.fail(w, r, err)
		return
	}
	actor, err := a.Accounts.Login(r.Context(), in.Email, in.Password)
	a.session(w, r, http.StatusOK, actor, err)
}

func (a *API) listRestaurants(w http.ResponseWriter, r *http.Request) {
	v, err := a.Accounts.Restaurants(r.Context())
	a.respond(w, r, 200, map[string]any{"restaurants": v}, err)
}

func (a *API) getMenu(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id")
	if err != nil {
		a.fail(w, r, err)
		return
	}
	v, err := a.Accounts.Menu(r.Context(), id)
	a.respond(w, r, 200, map[string]any{"items": v}, err)
}

func (a *API) putMenuItem(w http.ResponseWriter, r *http.Request) {
	id, err := self(r)
	in := accounts.MenuItem{Available: true}
	if err == nil {
		err = decode(w, r, &in)
	}
	if err != nil {
		a.fail(w, r, err)
		return
	}
	v, err := a.Accounts.PutMenuItem(r.Context(), id, in)
	a.respond(w, r, 200, v, err)
}

// ---- orders ----

// orderBody accepts the documented fields plus common spellings, because
// clients of the evaluation API cannot know our exact item schema.
type orderBody struct {
	RestaurantID uuid.UUID `json:"restaurant_id"`
	Items        []struct {
		MenuItemID string        `json:"menu_item_id"`
		ItemID     string        `json:"item_id"`
		ID         string        `json:"id"`
		Name       string        `json:"name"`
		Quantity   int           `json:"quantity"`
		Qty        int           `json:"qty"`
		Price      *domain.Money `json:"price"`
		UnitPrice  *domain.Money `json:"unit_price"`
	} `json:"items"`
	Dropoff  *domain.Point `json:"dropoff"`
	Delivery *domain.Point `json:"delivery_location"`
}

func firstOf(s ...string) string {
	for _, v := range s {
		if v != "" {
			return v
		}
	}
	return ""
}

func (b orderBody) input() orders.CreateInput {
	in := orders.CreateInput{RestaurantID: b.RestaurantID, Dropoff: b.Dropoff}
	if in.Dropoff == nil {
		in.Dropoff = b.Delivery
	}
	for _, it := range b.Items {
		item := orders.ItemInput{MenuItemID: firstOf(it.MenuItemID, it.ItemID, it.ID), Name: it.Name, Quantity: it.Quantity, Price: it.Price}
		if item.Quantity == 0 {
			item.Quantity = it.Qty
		}
		if item.Price == nil {
			item.Price = it.UnitPrice
		}
		in.Items = append(in.Items, item)
	}
	return in
}

func (a *API) createOrder(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if key == "" || len(key) > 255 {
		a.fail(w, r, domain.E(400, "IDEMPOTENCY_KEY_REQUIRED", "Send an Idempotency-Key header of 1 to 255 characters."))
		return
	}
	raw, err := readBody(w, r)
	var body orderBody
	if err == nil {
		err = parseJSON(raw, &body)
	}
	if err != nil {
		a.fail(w, r, err)
		return
	}
	hash, err := orders.HashRequest(raw)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	resp, replayed, err := a.Orders.Create(r.Context(), auth.ActorFrom(r.Context()).ID, key, hash, body.input())
	status := http.StatusCreated
	if replayed {
		status = http.StatusOK
		w.Header().Set("Idempotent-Replayed", "true")
	}
	a.respond(w, r, status, resp, err)
}

func (a *API) listOrders(w http.ResponseWriter, r *http.Request) {
	status := domain.Status(strings.ToUpper(r.URL.Query().Get("status")))
	if status != "" && !status.Valid() {
		a.fail(w, r, domain.Invalid("Unknown status."))
		return
	}
	limit := 50
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 200 {
			a.fail(w, r, domain.Invalid("limit must be between 1 and 200."))
			return
		}
		limit = n
	}
	v, err := a.Orders.List(r.Context(), auth.ActorFrom(r.Context()), string(status), limit)
	a.respond(w, r, 200, map[string]any{"orders": v}, err)
}

func (a *API) getOrder(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id")
	if err != nil {
		a.fail(w, r, err)
		return
	}
	o, err := a.Orders.Get(r.Context(), auth.ActorFrom(r.Context()), id)
	a.respond(w, r, 200, o, err)
}

func (a *API) setStatus(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id")
	var in struct {
		Status string `json:"status"`
		Reason string `json:"reason"`
	}
	if err == nil {
		err = decode(w, r, &in)
	}
	to := domain.Status(strings.ToUpper(strings.TrimSpace(in.Status)))
	if err == nil && !to.Valid() {
		err = domain.Invalid("status must be one of ACCEPTED, READY, PICKED_UP, DELIVERED, CANCELLED.")
	}
	if err == nil && len(in.Reason) > 500 {
		err = domain.Invalid("reason is too long.")
	}
	if err != nil {
		a.fail(w, r, err)
		return
	}
	o, err := a.Orders.SetStatus(r.Context(), auth.ActorFrom(r.Context()), id, to, in.Reason)
	a.respond(w, r, 200, o, err)
}

// ---- payments ----

func (a *API) webhook(w http.ResponseWriter, r *http.Request) {
	raw, err := readBody(w, r) // the signature covers these exact bytes
	if err != nil {
		a.fail(w, r, err)
		return
	}
	res, err := a.Payments.Handle(r.Context(), r.Header.Get("X-Signature"), raw)
	a.respond(w, r, 200, res, err)
}

func (a *API) mockPay(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id")
	if err != nil {
		a.fail(w, r, err)
		return
	}
	res, err := a.Payments.MockPay(r.Context(), auth.ActorFrom(r.Context()).ID, id)
	a.respond(w, r, 200, res, err)
}

// ---- riders ----

// flexTime accepts RFC 3339 strings and Unix seconds or milliseconds.
type flexTime struct{ time.Time }

func (t *flexTime) UnmarshalJSON(b []byte) error {
	if bytes.HasPrefix(b, []byte(`"`)) {
		return t.Time.UnmarshalJSON(b)
	}
	f, err := strconv.ParseFloat(string(b), 64)
	if err != nil || f <= 0 || f > 1e14 {
		return errors.New("invalid timestamp")
	}
	if f < 1e11 { // seconds until the year 5138
		f *= 1000
	}
	t.Time = time.UnixMilli(int64(math.Round(f)))
	return nil
}

func (a *API) postLocation(w http.ResponseWriter, r *http.Request) {
	id, err := self(r)
	var in struct {
		Lat        *float64  `json:"lat"`
		Lng        *float64  `json:"lng"`
		Latitude   *float64  `json:"latitude"`
		Longitude  *float64  `json:"longitude"`
		Timestamp  *flexTime `json:"timestamp"`
		RecordedAt *flexTime `json:"recorded_at"`
		Seq        *int64    `json:"seq"`
	}
	if err == nil {
		err = decode(w, r, &in)
	}
	if in.Lat == nil {
		in.Lat = in.Latitude
	}
	if in.Lng == nil {
		in.Lng = in.Longitude
	}
	if err == nil && (in.Lat == nil || in.Lng == nil) {
		err = domain.Invalid("lat and lng are required.")
	}
	if err != nil {
		a.fail(w, r, err)
		return
	}
	if in.Timestamp == nil {
		in.Timestamp = in.RecordedAt
	}
	var at *time.Time
	if in.Timestamp != nil {
		at = &in.Timestamp.Time
	}
	got, err := a.Locations.Update(r.Context(), id, riders.Ping{Point: domain.Point{Lat: *in.Lat, Lng: *in.Lng}, RecordedAt: at, Seq: in.Seq})
	a.respond(w, r, 200, map[string]any{"ok": true, "online_for_seconds": int(a.cfg.HeartbeatTTL.Seconds()),
		"received_at": got.ReceivedAt, "duplicate": got.Duplicate}, err)
}

func (a *API) listOffers(w http.ResponseWriter, r *http.Request) {
	id, err := self(r)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	v, err := a.Offers.Pending(r.Context(), id)
	a.respond(w, r, 200, map[string]any{"offers": v}, err)
}

func (a *API) acceptOffer(w http.ResponseWriter, r *http.Request) {
	rider, err := self(r)
	var offer, orderID uuid.UUID
	if err == nil {
		offer, err = pathID(r, "offerId")
	}
	if err == nil {
		orderID, err = a.Offers.Accept(r.Context(), rider, offer)
	}
	if err != nil {
		a.fail(w, r, err)
		return
	}
	o, err := a.Orders.Get(r.Context(), auth.ActorFrom(r.Context()), orderID)
	a.respond(w, r, 200, struct {
		domain.Order
		OfferID uuid.UUID `json:"offer_id"`
	}{o, offer}, err)
}

func (a *API) rejectOffer(w http.ResponseWriter, r *http.Request) {
	rider, err := self(r)
	var offer uuid.UUID
	if err == nil {
		offer, err = pathID(r, "offerId")
	}
	if err == nil {
		err = a.Offers.Reject(r.Context(), rider, offer)
	}
	a.respond(w, r, 200, map[string]any{"offer_id": offer, "status": "REJECTED"}, err)
}

// ---- support ----

func (a *API) ask(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), a.cfg.LLMTimeout+10*time.Second)
	defer cancel()
	var in struct {
		OrderID  string `json:"order_id"`
		Question string `json:"question"`
		Message  string `json:"message"`
	}
	if err := decode(w, r, &in); err != nil {
		a.fail(w, r, err)
		return
	}
	v, err := a.Support.Ask(ctx, auth.ActorFrom(ctx), in.OrderID, firstOf(in.Question, in.Message))
	a.respond(w, r, 200, v, err)
}

// ---- admin ----

func report[T any](a *API, f func(context.Context, time.Duration) (T, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		window := time.Hour
		if v := r.URL.Query().Get("window"); v != "" {
			d, err := time.ParseDuration(v)
			if err != nil || d < time.Minute || d > 7*24*time.Hour {
				a.fail(w, r, domain.Invalid("window must be a duration between 1m and 168h."))
				return
			}
			window = d
		}
		v, err := f(r.Context(), window)
		a.respond(w, r, 200, v, err)
	}
}

func (a *API) integrity(w http.ResponseWriter, r *http.Request) {
	v, err := a.Analytics.Integrity(r.Context())
	a.respond(w, r, 200, v, err)
}

func (a *API) explainDispatch(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id")
	if err != nil {
		a.fail(w, r, err)
		return
	}
	v, err := a.Engine.Explain(r.Context(), id)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	attempts, err := a.Engine.Attempts(r.Context(), id)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	latency, err := a.Engine.Latency(r.Context(), id)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	tl, err := a.Analytics.Timeline(r.Context(), id, true)
	a.respond(w, r, 200, map[string]any{"order_id": id, "latency": latency, "decisions": v, "attempts": attempts, "timeline": tl}, err)
}

func (a *API) redispatch(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id")
	if err == nil {
		err = a.Engine.Redispatch(r.Context(), id)
	}
	a.respond(w, r, 202, map[string]any{"order_id": id, "status": "QUEUED"}, err)
}

// ---- evaluation ----

func (a *API) evalActors(w http.ResponseWriter, r *http.Request) {
	var in evalhooks.Request
	if err := decode(w, r, &in); err != nil {
		a.fail(w, r, err)
		return
	}
	v, err := a.Eval.Create(r.Context(), in)
	a.respond(w, r, http.StatusCreated, v, err)
}

// ---- server-sent events ----

// sse prepares the response and returns a frame writer. Each write gets its
// own deadline, so a stalled client is dropped instead of holding a goroutine.
func sse(w http.ResponseWriter) func(event, id string, data any) error {
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache, no-transform")
	h.Set("X-Accel-Buffering", "no") // stop reverse proxies from buffering
	rc := http.NewResponseController(w)
	first := true
	return func(event, id string, data any) error {
		b, err := json.Marshal(data)
		if err != nil {
			return err
		}
		if err := rc.SetWriteDeadline(time.Now().Add(10 * time.Second)); err != nil {
			return err
		}
		var buf bytes.Buffer
		if first {
			// Spread out, so that a restart does not bring everybody back at once.
			fmt.Fprintf(&buf, "retry: %d\n\n", 1000+rand.IntN(2000))
			first = false
		}
		if id != "" {
			fmt.Fprintf(&buf, "id: %s\n", id)
		}
		fmt.Fprintf(&buf, "event: %s\ndata: %s\n\n", event, b)
		if _, err := w.Write(buf.Bytes()); err != nil {
			return err
		}
		return rc.Flush()
	}
}

// serveStream runs a stream until the client leaves or its token expires.
func (a *API) serveStream(w http.ResponseWriter, r *http.Request, run func(context.Context, func(string, string, any) error) error) {
	platform.SSEConnections.Inc()
	defer platform.SSEConnections.Dec()
	exp, _ := r.Context().Value(tokenExpiryKey).(time.Time)
	ctx, cancel := context.WithDeadline(r.Context(), exp)
	defer cancel()
	emit, started := sse(w), false
	err := run(ctx, func(event, id string, data any) error {
		started = true
		return emit(event, id, data)
	})
	if err != nil && ctx.Err() == nil {
		a.log.Info("stream ended", "request_id", requestID(ctx), "err", err)
		if !started { // no headers sent yet: say so instead of an empty 200
			h := w.Header()
			h.Del("Cache-Control")
			a.fail(w, r, fmt.Errorf("%w: %w", domain.E(503, "STREAM_UNAVAILABLE", "Live updates are not available right now. Please reconnect."), err))
		}
	}
}

func (a *API) track(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id")
	if err == nil {
		_, err = a.Orders.Get(r.Context(), auth.ActorFrom(r.Context()), id)
	}
	if err != nil {
		a.fail(w, r, err)
		return
	}
	last := firstOf(r.Header.Get("Last-Event-ID"), r.URL.Query().Get("last_event_id"))
	a.serveStream(w, r, func(ctx context.Context, emit func(string, string, any) error) error {
		return a.Tracker.Stream(ctx, id, last, emit)
	})
}

func (a *API) streamOffers(w http.ResponseWriter, r *http.Request) {
	id, err := self(r)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	a.serveStream(w, r, func(ctx context.Context, emit func(string, string, any) error) error {
		return a.Tracker.StreamOffers(ctx, id, emit)
	})
}
