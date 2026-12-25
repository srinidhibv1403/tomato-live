package tests

import (
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"tomatolive/internal/config"
	"tomatolive/internal/domain"
	"tomatolive/internal/payments"
	"tomatolive/internal/support"
)

func TestAuth(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	id := e.order(rest, cust)
	path := "/api/orders/" + id

	e.do("GET", path, "", nil).want(t, 401, "UNAUTHORIZED")
	e.do("GET", path, "not.a.jwt", nil).want(t, 401, "UNAUTHORIZED")
	expired, _ := e.tokens.IssueFor(domain.Actor{ID: cust.id, Role: domain.RoleCustomer}, -time.Minute)
	e.do("GET", path, expired, nil).want(t, 401, "UNAUTHORIZED")
	// alg=none must never be accepted
	e.do("GET", path, "eyJhbGciOiJub25lIn0."+strings.Split(cust.token, ".")[1]+".", nil).want(t, 401, "UNAUTHORIZED")
	// wrong role
	e.do("POST", "/api/orders", rest.token, orderBody(rest), "Idempotency-Key", "k").want(t, 403, "FORBIDDEN")
	e.do("GET", "/api/admin/analytics/overview", cust.token, nil).want(t, 403, "FORBIDDEN")
	// the query token works only for streams
	e.do("GET", path+"?access_token="+cust.token, "", nil).want(t, 401, "UNAUTHORIZED")

	r := e.do("GET", path, "", nil)
	body := r.body["error"].(map[string]any)
	if body["request_id"] == "" || body["request_id"] != r.hdr.Get("X-Request-ID") {
		t.Fatalf("error envelope lacks the request id: %s", r.raw)
	}
}

func TestRegisterLoginAndMenuPricing(t *testing.T) {
	e := newEnv(t)
	reg := func(m map[string]any) resp { return e.do("POST", "/api/auth/register", "", m) }
	r := reg(map[string]any{"role": "restaurant", "name": "Real Place", "email": "r@example.com", "password": "password1", "location": center}).want(t, 201, "")
	restID, restTok := r.str("id"), r.str("token")
	c := reg(map[string]any{"role": "customer", "name": "C", "email": "c@example.com", "password": "password1", "location": at(1)}).want(t, 201, "")
	reg(map[string]any{"role": "customer", "name": "C", "email": "C@example.com", "password": "password1"}).want(t, 409, "EMAIL_TAKEN")
	reg(map[string]any{"role": "admin", "name": "X", "email": "x@example.com", "password": "password1"}).want(t, 422, "VALIDATION_FAILED")
	e.do("POST", "/api/auth/login", "", map[string]string{"email": "c@example.com", "password": "wrong-one"}).want(t, 401, "INVALID_CREDENTIALS")
	e.do("POST", "/api/auth/login", "", map[string]string{"email": "c@example.com", "password": "password1"}).want(t, 200, "")

	item := e.do("PUT", "/api/restaurants/"+restID+"/menu", restTok, map[string]any{"name": "Thali", "price": 249.5}).want(t, 200, "")
	order := func(items ...any) resp {
		return e.do("POST", "/api/orders", c.str("token"), map[string]any{"restaurant_id": restID, "items": items, "total": 1}, "Idempotency-Key", uuid.NewString())
	}
	// A real restaurant ignores client prices and totals, and rejects unknown items.
	got := order(map[string]any{"menu_item_id": item.str("id"), "quantity": 2, "price": 1}).want(t, 201, "")
	if got.body["total"] != 499.0 {
		t.Fatalf("total = %v, want 499 from the menu", got.body["total"])
	}
	order(map[string]any{"name": "Not on the menu", "quantity": 1, "price": 1}).want(t, 422, "VALIDATION_FAILED")
}

func TestOrderIdempotency(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	create := func(body any, key string) resp {
		return e.do("POST", "/api/orders", cust.token, body, "Idempotency-Key", key)
	}
	first := create(orderBody(rest), "key-1").want(t, 201, "")
	if first.body["status"] != "PLACED" || first.body["total"] != 500.0 || first.str("id") == "" {
		t.Fatalf("bad order: %s", first.raw)
	}
	again := create(orderBody(rest), "key-1").want(t, 200, "")
	if again.str("id") != first.str("id") {
		t.Fatal("a retry created a second order")
	}
	changed := orderBody(rest)
	changed["items"].([]any)[0].(map[string]any)["quantity"] = 3
	create(changed, "key-1").want(t, 409, "IDEMPOTENCY_KEY_REUSED")
	e.do("POST", "/api/orders", cust.token, orderBody(rest)).want(t, 400, "IDEMPOTENCY_KEY_REQUIRED")

	// Concurrent identical requests also produce exactly one order.
	var wg sync.WaitGroup
	ids := make([]string, 20)
	for i := range ids {
		wg.Go(func() { ids[i] = create(orderBody(rest), "key-2").str("id") })
	}
	wg.Wait()
	for _, id := range ids {
		if id == "" || id != ids[0] {
			t.Fatalf("concurrent retries disagree: %v", ids)
		}
	}
	if n := e.count(`SELECT count(*) FROM orders`); n != 2 {
		t.Fatalf("%d orders, want 2", n)
	}
}

func TestOrderValidation(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	try := func(mut func(map[string]any)) resp {
		b := orderBody(rest)
		mut(b)
		return e.do("POST", "/api/orders", cust.token, b, "Idempotency-Key", uuid.NewString())
	}
	try(func(b map[string]any) { b["items"] = []any{} }).want(t, 422, "VALIDATION_FAILED")
	try(func(b map[string]any) { b["items"] = []any{map[string]any{"name": "a", "quantity": -1}} }).want(t, 422, "VALIDATION_FAILED")
	try(func(b map[string]any) { b["items"] = []any{map[string]any{"name": "a", "quantity": 1, "price": -5}} }).want(t, 422, "VALIDATION_FAILED")
	try(func(b map[string]any) { b["restaurant_id"] = uuid.New() }).want(t, 404, "RESTAURANT_NOT_FOUND")
	try(func(b map[string]any) { b["dropoff"] = domain.Point{Lat: 99} }).want(t, 422, "VALIDATION_FAILED")
	e.do("POST", "/api/orders", cust.token, []byte(`{nope`), "Idempotency-Key", "x").want(t, 400, "INVALID_JSON")
}

func TestStateMachineOverHTTP(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	_, others, strangers := e.actors(0, 1, 1, 1)
	id := e.order(rest, cust)

	e.status(rest, id, "ACCEPTED").want(t, 409, "PAYMENT_NOT_VERIFIED")
	e.status(rest, id, "READY").want(t, 409, "ILLEGAL_TRANSITION")
	e.do("GET", "/api/orders/"+id, strangers[0].token, nil).want(t, 403, "FORBIDDEN")
	e.status(others[0], id, "ACCEPTED").want(t, 403, "FORBIDDEN")
	e.pay(id)
	e.status(cust, id, "ACCEPTED").want(t, 403, "FORBIDDEN")
	e.status(rest, id, "ACCEPTED").want(t, 200, "")
	e.status(cust, id, "CANCELLED").want(t, 409, "CANCELLATION_NOT_ALLOWED")
	e.status(rest, id, "BOGUS").want(t, 422, "VALIDATION_FAILED")
	e.status(rest, id, "READY").want(t, 200, "")
	e.status(rest, id, "READY").want(t, 409, "ILLEGAL_TRANSITION")

	rider := e.riderAt(1, 1)
	e.process(id)
	e.accept(rider, e.offers(rider)[0].OfferID).want(t, 200, "")
	e.status(rest, id, "PICKED_UP").want(t, 403, "FORBIDDEN")
	e.status(rider, id, "DELIVERED").want(t, 409, "ILLEGAL_TRANSITION")
	e.status(rider, id, "PICKED_UP").want(t, 200, "")
	e.status(rest, id, "CANCELLED").want(t, 409, "CANCELLATION_NOT_ALLOWED")

	// Admin override: needs a reason and leaves an audit trail.
	admin := e.adminToken()
	e.do("POST", "/api/orders/"+id+"/status", admin, map[string]string{"status": "CANCELLED"}).want(t, 422, "VALIDATION_FAILED")
	r := e.do("POST", "/api/orders/"+id+"/status", admin, map[string]string{"status": "CANCELLED", "reason": "accident"}).want(t, 200, "")
	if r.body["payment_status"] != "REFUND_PENDING" {
		t.Fatalf("a paid cancelled order must be refunded: %s", r.raw)
	}
	if e.count(`SELECT count(*) FROM audit_logs WHERE entity_id = $1`, id) != 1 {
		t.Fatal("override was not audited")
	}
	if e.count(`SELECT reserved_slots FROM riders WHERE id = $1`, rider.id) != 0 {
		t.Fatal("cancellation did not free the rider")
	}

	free := e.order(rest, cust)
	e.status(cust, free, "CANCELLED").want(t, 200, "")
	e.checkInvariants()
}

func TestPaymentWebhook(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	id := e.order(rest, cust)
	body := webhookBody("evt_1", id, 500)

	e.webhook(body, "").want(t, 401, "INVALID_SIGNATURE")
	e.webhook(body, payments.Sign([]byte("wrong"), time.Now(), body)).want(t, 401, "INVALID_SIGNATURE")
	e.webhook(webhookBody("evt_1", id, 1), sign(body)).want(t, 401, "INVALID_SIGNATURE") // altered body
	old := payments.Sign([]byte(webhookSecret), time.Now().Add(-time.Hour), body)
	e.webhook(body, old).want(t, 401, "SIGNATURE_EXPIRED")
	future := payments.Sign([]byte(webhookSecret), time.Now().Add(time.Hour), body)
	e.webhook(body, future).want(t, 401, "SIGNATURE_EXPIRED")

	wrong := webhookBody("evt_1", id, 499)
	e.webhook(wrong, sign(wrong)).want(t, 422, "AMOUNT_MISMATCH")
	usd := []byte(`{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"` + id + `","amount":500,"currency":"USD"}}`)
	e.webhook(usd, sign(usd)).want(t, 422, "CURRENCY_MISMATCH")
	ghost := webhookBody("evt_g", uuid.NewString(), 500)
	e.webhook(ghost, sign(ghost)).want(t, 404, "ORDER_NOT_FOUND")
	if e.count(`SELECT count(*) FROM payments`) != 0 {
		t.Fatal("a rejected webhook left a payment behind")
	}

	// 20 simultaneous deliveries of one event settle the order exactly once.
	var wg sync.WaitGroup
	var mu sync.Mutex
	applied := 0
	for range 20 {
		wg.Go(func() {
			r := e.webhook(body, sign(body))
			mu.Lock()
			defer mu.Unlock()
			if r.code != 200 {
				t.Errorf("webhook: %d %s", r.code, r.raw)
			}
			if r.body["duplicate"] == false {
				applied++
			}
		})
	}
	wg.Wait()
	if applied != 1 || e.count(`SELECT count(*) FROM payments WHERE order_id = $1`, id) != 1 {
		t.Fatalf("event applied %d times", applied)
	}
	reused := webhookBody("evt_1", id, 1)
	e.webhook(reused, sign(reused)).want(t, 409, "EVENT_ID_REUSED")
	second := webhookBody("evt_2", id, 500)
	if r := e.webhook(second, sign(second)).want(t, 200, ""); r.str("outcome") != "already_paid" {
		t.Fatalf("second charge: %s", r.raw)
	}
	if r := e.do("GET", "/api/orders/"+id, cust.token, nil); r.str("payment_status") != "PAID" {
		t.Fatalf("order not paid: %s", r.raw)
	}

	// Independent vector: printf '1700000000.{"id":"evt"}' | openssl dgst -sha256 -hmac integration-webhook-secret
	got := payments.Sign([]byte(webhookSecret), time.Unix(1700000000, 0), []byte(`{"id":"evt"}`))
	if got != "t=1700000000,v1=d9ee2fdca8c81a09f56d1f5d3a3db466bf492a5a4c999e63edeaa7b70e068751" {
		t.Fatal(got)
	}
	other := e.order(rest, cust)
	e.do("POST", "/api/payments/mock/"+other, cust.token, nil).want(t, 200, "")
}

func TestRiderLocation(t *testing.T) {
	e := newEnv(t, func(c *config.Config, _ *support.Provider) { c.HeartbeatTTL = 2 * time.Second })
	rs, _, _ := e.actors(2, 0, 0, 1)
	r := rs[0]
	path := "/api/riders/" + r.id.String() + "/location"
	post := func(b map[string]any) resp { return e.do("POST", path, r.token, b) }
	now := time.Now()

	post(map[string]any{"lat": 12.97, "lng": 77.59, "timestamp": now.Format(time.RFC3339Nano)}).want(t, 200, "")
	post(map[string]any{"lat": 91, "lng": 77}).want(t, 422, "VALIDATION_FAILED")
	post(map[string]any{"lat": 12, "lng": 181}).want(t, 422, "VALIDATION_FAILED")
	post(map[string]any{"lat": 12}).want(t, 422, "VALIDATION_FAILED")
	post(map[string]any{"lat": "x", "lng": 1}).want(t, 400, "INVALID_JSON")
	post(map[string]any{"lat": 12, "lng": 77, "timestamp": now.Add(-time.Second).UnixMilli()}).want(t, 409, "STALE_LOCATION") // out of order
	post(map[string]any{"lat": 12, "lng": 77, "timestamp": now.Add(-time.Hour).Unix()}).want(t, 409, "STALE_LOCATION")
	post(map[string]any{"lat": 12, "lng": 77, "timestamp": now.Add(time.Hour).Unix()}).want(t, 422, "VALIDATION_FAILED")
	e.do("POST", path, rs[1].token, map[string]any{"lat": 12, "lng": 77}).want(t, 403, "FORBIDDEN")
	loc, err := e.app.Locations.Get(e.ctx, r.id)
	must(t, err)
	if loc == nil || loc.Lat != 12.97 {
		t.Fatalf("rejected pings changed the position: %+v", loc)
	}

	// Silence for the heartbeat TTL takes the rider offline and off the map.
	eventually(t, 5*time.Second, "rider to go offline", func() bool {
		near, err := e.app.Locations.Nearby(e.ctx, domain.Point{Lat: 12.97, Lng: 77.59}, 50, 10)
		must(t, err)
		return len(near) == 0 || near[0].Offline // still in the index, but marked
	})
	_, err = e.app.Locations.PruneOffline(e.ctx)
	must(t, err)
	if n, _ := e.app.Redis.ZCard(e.ctx, e.cfg.RedisPrefix+"geo").Result(); n != 0 {
		t.Fatalf("janitor left %d riders in the GEO index", n)
	}
	if e.count(`SELECT count(*) FROM rider_locations`) != 0 {
		t.Fatal("pings must not write to PostgreSQL synchronously")
	}
}

func TestEvalActorsContract(t *testing.T) {
	e := newEnv(t)
	r := e.do("POST", "/api/eval/actors", "", []byte(`{"riders":100,"restaurants":10,"customers":100,"near":{"lat":12.9716,"lng":77.5946},"rider_capacity":2}`)).want(t, 201, "")
	for k, n := range map[string]int{"riders": 100, "restaurants": 10, "customers": 100} {
		list := r.body[k].([]any)
		first := list[0].(map[string]any)
		if len(list) != n || first["id"] == "" || first["token"] == "" {
			t.Fatalf("%s: %d entries, first %v", k, len(list), first)
		}
	}
	rider := r.body["riders"].([]any)[0].(map[string]any)
	if rider["capacity"] != 2.0 {
		t.Fatalf("capacity = %v", rider["capacity"])
	}
	offers := e.do("GET", "/api/riders/"+rider["id"].(string)+"/offers", rider["token"].(string), nil).want(t, 200, "")
	if strings.TrimSpace(string(offers.raw)) != `{"offers":[]}` {
		t.Fatalf("empty offers = %s", offers.raw)
	}
	near, err := e.app.Locations.Nearby(e.ctx, center, 3, 200)
	must(t, err)
	if len(near) != 100 {
		t.Fatalf("%d riders online near the point, want 100", len(near))
	}
	// A client whose clock runs a little slow must still be able to ping.
	e.do("POST", "/api/riders/"+rider["id"].(string)+"/location", rider["token"].(string),
		map[string]any{"lat": 12.97, "lng": 77.59, "timestamp": time.Now().Add(-3 * time.Second).Unix()}).want(t, 200, "")
}

func TestEvalHooksOffByDefault(t *testing.T) {
	e := newEnv(t, func(c *config.Config, _ *support.Provider) { c.EvalHooks = false; c.MockPayments = false })
	e.do("POST", "/api/eval/actors", "", map[string]any{"riders": 1}).want(t, 404, "NOT_FOUND")
}

func TestRateLimit(t *testing.T) {
	e := newEnv(t, func(c *config.Config, _ *support.Provider) { c.RatePerSecond = 1; c.RateBurst = 5 })
	_, _, cs := e.actors(0, 0, 1, 1)
	limited := 0
	for range 10 {
		if r := e.do("GET", "/api/orders", cs[0].token, nil); r.code == http.StatusTooManyRequests {
			limited++
		}
	}
	if limited < 4 {
		t.Fatalf("only %d of 10 requests were limited", limited)
	}
}

func TestAnalyticsAndHealth(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	rider := e.riderAt(1, 1)
	id := e.readyOrder(rest, cust)
	e.process(id)
	e.accept(rider, e.offers(rider)[0].OfferID).want(t, 200, "")
	admin := e.adminToken()
	ov := e.do("GET", "/api/admin/analytics/overview", admin, nil).want(t, 200, "")
	if ov.body["orders"] != 1.0 || ov.body["rider_utilization_pct"] != 100.0 {
		t.Fatalf("overview: %s", ov.raw)
	}
	d := e.do("GET", "/api/admin/analytics/dispatch?window=10m", admin, nil).want(t, 200, "")
	if d.body["assignment_success_rate_pct"] != 100.0 || d.body["offer_acceptance_rate_pct"] != 100.0 {
		t.Fatalf("dispatch: %s", d.raw)
	}
	e.do("GET", "/api/admin/analytics/delays", admin, nil).want(t, 200, "")
	ex := e.do("GET", "/api/admin/orders/"+id+"/dispatch", admin, nil).want(t, 200, "")
	var out struct {
		Decisions []struct {
			Decision struct {
				Chosen struct {
					RiderID uuid.UUID `json:"rider_id"`
				}
			}
		}
	}
	must(t, json.Unmarshal(ex.raw, &out))
	if len(out.Decisions) != 1 || out.Decisions[0].Decision.Chosen.RiderID != rider.id {
		t.Fatalf("explanation: %s", ex.raw)
	}
	e.do("GET", "/readyz", "", nil).want(t, 200, "")
	e.do("GET", "/healthz", "", nil).want(t, 200, "")
}
