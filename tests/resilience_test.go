package tests

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"tomatolive/internal/config"
	"tomatolive/internal/platform"
	"tomatolive/internal/support"
)

// cable is a TCP proxy that can be unplugged: existing connections break and
// new ones are dropped, as when a server goes away.
type cable struct {
	l      net.Listener
	target string
	mu     sync.Mutex
	cut    bool
	conns  map[net.Conn]struct{}
}

// through reroutes a connection URL over a new cable.
func through(t testing.TB, raw *string) *cable {
	t.Helper()
	u, err := url.Parse(*raw)
	must(t, err)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	c := &cable{l: l, target: u.Host, conns: map[net.Conn]struct{}{}}
	u.Host = l.Addr().String()
	*raw = u.String()
	go func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			go c.serve(in)
		}
	}()
	t.Cleanup(func() { l.Close(); c.unplug() })
	return c
}

func (c *cable) serve(in net.Conn) {
	defer in.Close()
	out, err := net.Dial("tcp", c.target)
	if err != nil {
		return
	}
	defer out.Close()
	c.mu.Lock()
	if c.cut {
		c.mu.Unlock()
		return
	}
	c.conns[in], c.conns[out] = struct{}{}, struct{}{}
	c.mu.Unlock()
	go func() { _, _ = io.Copy(out, in); out.Close() }()
	_, _ = io.Copy(in, out)
	c.mu.Lock()
	delete(c.conns, in)
	delete(c.conns, out)
	c.mu.Unlock()
}

func (c *cable) unplug() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cut = true
	for conn := range c.conns {
		conn.Close()
	}
}

func (c *cable) plugIn() { c.mu.Lock(); c.cut = false; c.mu.Unlock() }

func viaRedisCable(t testing.TB, c **cable) option {
	return func(cfg *config.Config, _ *support.Provider) { *c = through(t, &cfg.RedisURL) }
}

func (e *env) ping0(r actor, body map[string]any) resp {
	return e.do("POST", "/api/riders/"+r.id.String()+"/location", r.token, body)
}

func TestRedisOutageForClients(t *testing.T) {
	var redis *cable
	e := newEnv(t, viaRedisCable(t, &redis))
	rest, cust := e.kitchen()
	rider := e.riderAt(1, 1)
	id := e.readyOrder(rest, cust)
	e.process(id)
	e.accept(rider, e.offers(rider)[0].OfferID).want(t, 200, "")

	redis.unplug()
	start := time.Now()
	r := e.ping0(rider, map[string]any{"lat": 12.99, "lng": 77.6}).want(t, 503, "LOCATION_UNAVAILABLE")
	if r.hdr.Get("Retry-After") == "" || time.Since(start) > 4*time.Second {
		t.Fatalf("after %s, Retry-After %q", time.Since(start), r.hdr.Get("Retry-After"))
	}
	if r := e.do("GET", "/readyz", "", nil); r.code != 503 || r.body["ready"] != false {
		t.Fatalf("readyz without Redis: %d %s", r.code, r.raw)
	}
	e.do("GET", "/healthz", "", nil).want(t, 200, "") // alive: restarting would not help
	e.do("GET", "/workerz", "", nil).want(t, 503, "WORKER_STATUS_UNAVAILABLE")
	e.do("GET", "/api/orders/"+id+"/track", cust.token, nil).want(t, 503, "STREAM_UNAVAILABLE")
	// Whatever does not need Redis keeps working.
	e.do("GET", "/api/orders/"+id, cust.token, nil).want(t, 200, "")
	if a := e.ask(cust, id, "Where is my order?").want(t, 200, ""); !strings.Contains(a.str("answer"), "not available") {
		t.Fatalf("%s", a.raw)
	}
	e.status(rider, id, "PICKED_UP").want(t, 200, "")

	redis.plugIn()
	eventually(t, 5*time.Second, "pings to be stored again", func() bool {
		return e.ping0(rider, map[string]any{"lat": 12.98, "lng": 77.6}).code == 200
	})
	loc, err := e.app.Locations.Get(e.ctx, rider.id)
	must(t, err)
	if loc == nil || loc.Lat != 12.98 {
		t.Fatalf("a refused ping was stored, or an accepted one was not: %+v", loc)
	}
	e.do("GET", "/readyz", "", nil).want(t, 200, "")
}

// Small Redis plans allow few connections. However many requests overlap, one
// process must stay within its share.
func TestRedisConnectionLimit(t *testing.T) {
	e := newEnv(t)
	var wg sync.WaitGroup
	for range 60 {
		wg.Go(func() { e.app.Redis.BLPop(e.ctx, time.Second, e.cfg.RedisPrefix+"empty") })
		wg.Go(func() {
			p := e.app.Redis.Pipeline()
			p.BLPop(e.ctx, time.Second, e.cfg.RedisPrefix+"empty")
			_, _ = p.Exec(e.ctx)
		})
	}
	time.Sleep(500 * time.Millisecond)
	s := e.app.Redis.PoolStats()
	n := int(s.TotalConns)
	if s.PipelineStats != nil {
		n += int(s.PipelineStats.TotalConns)
	}
	if n == 0 || n > e.cfg.RedisPoolSize {
		t.Fatalf("%d connections open, the limit is %d", n, e.cfg.RedisPoolSize)
	}
	wg.Wait()
}

// A deploy during a Redis interruption must not end in a crash loop.
func TestStartWithoutRedis(t *testing.T) {
	var redis *cable
	e := newEnv(t, func(c *config.Config, _ *support.Provider) {
		redis = through(t, &c.RedisURL)
		redis.unplug()
	})
	e.do("GET", "/healthz", "", nil).want(t, 200, "")
	e.do("GET", "/readyz", "", nil).want(t, 503, "")
	rest, cust := e.kitchen()
	id := e.readyOrder(rest, cust)
	e.startWorker()

	redis.plugIn()
	eventually(t, 5*time.Second, "readiness", func() bool { return e.do("GET", "/readyz", "", nil).code == 200 })
	rider := e.riderAt(1, 5)
	eventually(t, 15*time.Second, "the order to be offered", func() bool { return len(e.offers(rider)) == 1 })
	e.accept(rider, e.offers(rider)[0].OfferID).want(t, 200, "")
	st := e.do("GET", "/api/orders/"+id, cust.token, nil).want(t, 200, "")
	if !strings.Contains(string(st.raw), rider.id.String()) {
		t.Fatalf("not assigned: %s", st.raw)
	}
	e.checkInvariants()
}

// The order commits while Redis is down, so its event cannot be published.
// PostgreSQL holds it until the publisher gets through.
func TestReadyDuringRedisOutage(t *testing.T) {
	var redis *cable
	e := newEnv(t, viaRedisCable(t, &redis))
	rest, cust := e.kitchen()
	rider := e.riderAt(1, 5)
	stop := e.startWorker()
	redis.unplug()
	ids := []string{e.readyOrder(rest, cust), e.readyOrder(rest, cust)}
	failing := `SELECT count(*) FROM dispatch_jobs WHERE publish_failures >= 2 AND last_error LIKE 'publish: %'`
	eventually(t, 25*time.Second, "failed attempts to be recorded", func() bool { return e.count(failing) == 2 })
	stop() // the publisher restarts as well
	redis.plugIn()
	back := time.Now()
	e.startWorker()
	eventually(t, 10*time.Second, "both orders to be offered", func() bool { return len(e.offers(rider)) == 2 })
	t.Logf("dispatched %s after Redis came back", time.Since(back).Round(time.Millisecond))
	eventually(t, 5*time.Second, "failure counters to be cleared", func() bool {
		return e.count(`SELECT count(*) FROM dispatch_jobs WHERE publish_failures > 0 OR last_error IS NOT NULL`) == 0
	})
	for _, id := range ids {
		if n := e.count(`SELECT count(*) FROM rider_offers WHERE order_id = $1`, id); n != 1 {
			t.Fatalf("%d offers", n)
		}
	}
	e.checkInvariants()
}

// A deploy can stop the publisher while it is waiting for Redis. It must hand
// the order back rather than leave it leased until the lease runs out.
func TestPublisherStoppedWhilePublishing(t *testing.T) {
	var redis *cable
	e := newEnv(t, viaRedisCable(t, &redis))
	rest, cust := e.kitchen()
	rider := e.riderAt(1, 5)
	stop := e.startWorker()
	redis.unplug()
	id := e.readyOrder(rest, cust)
	leased := `SELECT count(*) FROM dispatch_jobs WHERE order_id = $1 AND next_attempt_at > now() + interval '10 seconds'`
	eventually(t, 10*time.Second, "the publisher to take the order", func() bool { return e.count(leased, id) == 1 })
	stop()
	redis.plugIn()
	e.startWorker()
	eventually(t, 5*time.Second, "the order to be offered", func() bool { return len(e.offers(rider)) == 1 })
	e.checkInvariants()
}

func TestPostgresOutage(t *testing.T) {
	var pg *cable
	e := newEnv(t, func(c *config.Config, _ *support.Provider) { pg = through(t, &c.DatabaseURL) })
	rest, cust := e.kitchen()
	rider := e.riderAt(1, 5)
	id := e.readyOrder(rest, cust)
	pg.unplug()
	e.startWorker() // it reads the message but cannot process it
	e.do("GET", "/readyz", "", nil).want(t, 503, "")
	if r := e.do("GET", "/api/orders/"+id, cust.token, nil); r.code < 500 {
		t.Fatalf("an answer without a database: %d %s", r.code, r.raw)
	}
	time.Sleep(1500 * time.Millisecond)
	pg.plugIn()
	eventually(t, 12*time.Second, "the order to be offered", func() bool {
		r := e.do("GET", "/api/riders/"+rider.id.String()+"/offers", rider.token, nil)
		return r.code == 200 && strings.Contains(string(r.raw), id)
	})
	e.checkInvariants()
}

// A healthy order whose message failed often, during an outage that is over by
// now, is dispatched and not given up.
func TestLastTryBeforeDeadLetter(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	rider := e.riderAt(1, 1)
	id := e.readyOrder(rest, cust)
	stream := e.cfg.RedisPrefix + "stream:dispatch"
	must(t, e.app.Redis.XGroupCreateMkStream(e.ctx, stream, "dispatchers", "0").Err())
	msgs, err := e.app.Redis.XRange(e.ctx, stream, "-", "+").Result()
	must(t, err)
	must(t, e.app.Redis.XGroupSetID(e.ctx, stream, "dispatchers", "$").Err())
	must(t, e.app.Redis.Do(e.ctx, "XCLAIM", stream, "dispatchers", "gone", 0, msgs[0].ID, "RETRYCOUNT", 9, "FORCE").Err())
	e.exec(`UPDATE dispatch_jobs SET next_attempt_at = now() + interval '1 hour'`) // only the message can help
	e.startWorker()
	eventually(t, 6*time.Second, "an offer", func() bool { return len(e.offers(rider)) == 1 })
	if _, dead, err := e.app.Queue.Stats(e.ctx); err != nil || dead != 0 || e.count(`SELECT count(*) FROM dispatch_jobs WHERE status = 'FAILED'`) != 0 {
		t.Fatalf("given up: %d dead letters, %v (order %s)", dead, err, id)
	}
}

func TestConcurrentPublishers(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	e.riderAt(1, 20)
	e.riderAt(2, 20)
	const n = 30
	for range n {
		e.readyOrder(rest, cust)
	}
	// As if the API had crashed after every commit, before publishing.
	stream := e.cfg.RedisPrefix + "stream:dispatch"
	must(t, e.app.Redis.Del(e.ctx, stream).Err())
	for range 3 {
		e.startWorker()
	}
	eventually(t, 25*time.Second, "every order to be offered", func() bool { return e.count(`SELECT count(*) FROM rider_offers`) == n })
	if got := e.app.Redis.XLen(e.ctx, stream).Val(); got != n {
		t.Errorf("%d messages for %d orders: publishers did not divide the work", got, n)
	}
	e.checkInvariants()
}

// The first rider's offer expires, a second rider accepts, then the first
// rider's accept finally arrives.
func TestLateAcceptCannotReplaceAssignment(t *testing.T) {
	e := newEnv(t, offerTTL(500*time.Millisecond))
	rest, cust := e.kitchen()
	slow, quick := e.riderAt(0.5, 1), e.riderAt(1, 1)
	id := e.readyOrder(rest, cust)
	e.process(id)
	old := e.offers(slow)[0].OfferID
	time.Sleep(600 * time.Millisecond)
	e.process(id)
	e.accept(quick, e.offers(quick)[0].OfferID).want(t, 200, "")
	e.accept(slow, old).want(t, 410, "OFFER_EXPIRED")
	if r := e.do("GET", "/api/orders/"+id, cust.token, nil); r.str("rider_id") != quick.id.String() {
		t.Fatalf("%s", r.raw)
	}
	e.checkInvariants()
}

func TestLocationSequence(t *testing.T) {
	e := newEnv(t)
	r := e.riderAt(1, 1)
	at := func(sec int) int64 { return time.Now().Add(time.Duration(sec) * time.Second).UnixMilli() }
	send := func(seq any, sec int, lat float64) resp {
		b := map[string]any{"lat": lat, "lng": 77.6, "timestamp": at(sec)}
		if seq != nil {
			b["seq"] = seq
		}
		return e.ping0(r, b)
	}
	if got := send(5, 0, 12.1).want(t, 200, ""); got.body["duplicate"] != false || got.str("received_at") == "" {
		t.Fatalf("%s", got.raw)
	}
	key := e.cfg.RedisPrefix + "hb:" + r.id.String()
	must(t, e.app.Redis.PExpire(e.ctx, key, 20*time.Second).Err())
	if got := send(5, 1, 12.2).want(t, 200, ""); got.body["duplicate"] != true {
		t.Fatalf("%s", got.raw)
	}
	if ttl := e.app.Redis.PTTL(e.ctx, key).Val(); ttl > 20*time.Second {
		t.Fatal("a replayed ping kept the rider online")
	}
	send(4, 2, 12.3).want(t, 409, "STALE_LOCATION") // older, although its clock says newer
	send(6, -3, 12.4).want(t, 200, "")              // newer, although the phone's clock was set back
	send(nil, 1, 12.5).want(t, 200, "")             // without a number the time decides
	send(6, 2, 12.6).want(t, 200, "")               // and the last number is not forgotten
	for _, bad := range []any{-1, 1.5, "x", 1 << 60} {
		if got := send(bad, 2, 12.7); got.code != 422 && got.code != 400 {
			t.Errorf("seq %v: %s", bad, got.raw)
		}
	}
	loc, err := e.app.Locations.Get(e.ctx, r.id)
	must(t, err)
	if loc.Lat != 12.5 {
		t.Fatalf("position %v", loc)
	}

	// Many instances, any order: the highest number wins.
	var wg sync.WaitGroup
	for i := 100; i > 50; i-- {
		wg.Go(func() { send(i, 0, 13+float64(i)/1000) })
	}
	wg.Wait()
	if loc, _ = e.app.Locations.Get(e.ctx, r.id); loc.Lat != 13.1 || loc.Seq == nil || *loc.Seq != 100 {
		t.Fatalf("position %+v", loc)
	}
}

type attempts struct {
	Latency  map[string]any
	Attempts []struct {
		Outcome    string
		Retry      int
		RiderID    *uuid.UUID `json:"rider_id"`
		Expires    *time.Time `json:"offer_expires_at"`
		Candidates []struct {
			RiderID uuid.UUID `json:"rider_id"`
			Result  string
			Age     *float64 `json:"location_age_seconds"`
		}
	}
}

func (e *env) attempts(id string) (a attempts) {
	e.t.Helper()
	must(e.t, json.Unmarshal(e.do("GET", "/api/admin/orders/"+id+"/dispatch", e.adminToken(), nil).want(e.t, 200, "").raw, &a))
	return a
}

func TestDispatchIsExplained(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	offline, full, stale := e.riderAt(0.1, 1), e.riderAt(0.2, 1), e.riderAt(0.3, 1)
	nearest, farther := e.riderAt(0.4, 1), e.riderAt(0.5, 1)
	hb := func(r actor) string { return e.cfg.RedisPrefix + "hb:" + r.id.String() }
	must(t, e.app.Redis.Del(e.ctx, hb(offline)).Err())
	e.exec(`UPDATE riders SET reserved_slots = 1 WHERE id = $1`, full.id)
	old := time.Now().Add(-20 * time.Second).UnixMilli()
	must(t, e.app.Redis.SetXX(e.ctx, hb(stale), fmt.Sprintf("%d|%d|%f|%f|", old, old, at(.3).Lat, at(.3).Lng), 40*time.Second).Err())

	id := e.readyOrder(rest, cust)
	e.process(id)
	got := e.attempts(id).Attempts
	want := map[uuid.UUID]string{offline.id: "offline", full.id: "at_capacity", stale.id: "stale_location", nearest.id: "selected", farther.id: "not_nearest"}
	if len(got) != 1 || got[0].Outcome != "offered" || *got[0].RiderID != nearest.id || got[0].Expires == nil || len(got[0].Candidates) != 5 {
		t.Fatalf("%+v", got)
	}
	for _, c := range got[0].Candidates {
		if c.Result != want[c.RiderID] || (c.Age == nil) != (c.RiderID == offline.id) {
			t.Errorf("rider %s: %q, want %q (age %v)", c.RiderID, c.Result, want[c.RiderID], c.Age)
		}
	}
	e.do("POST", "/api/riders/"+nearest.id.String()+"/offers/"+e.offers(nearest)[0].OfferID+"/reject", nearest.token, nil).want(t, 200, "")
	e.process(id)
	e.accept(farther, e.offers(farther)[0].OfferID).want(t, 200, "")
	a := e.attempts(id)
	if len(a.Attempts) != 2 || a.Attempts[1].Candidates[3].Result != "declined_this_order" || *a.Attempts[1].RiderID != farther.id {
		t.Fatalf("%+v", a.Attempts)
	}
	if s, _ := a.Latency["ready_to_accepted_seconds"].(float64); s <= 0 {
		t.Fatalf("latency %v", a.Latency)
	}
	e.process(id) // a late duplicate message decides nothing and records nothing
	if n := len(e.attempts(id).Attempts); n != 2 {
		t.Fatalf("%d attempts", n)
	}

	// An order that nobody can take is retried often but stored rarely.
	e.exec(`UPDATE riders SET is_active = false`)
	lonely := e.readyOrder(rest, cust)
	for range 10 {
		if out := e.process(lonely); out != "no_rider" {
			t.Fatal(out)
		}
	}
	var retries []int
	for _, a := range e.attempts(lonely).Attempts {
		retries = append(retries, a.Retry)
	}
	if fmt.Sprint(retries) != "[0 1 3 7]" {
		t.Fatalf("stored retries %v", retries)
	}
}

func TestMetricsAndWorkerStatus(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	rider := e.riderAt(1, 1)
	silent := e.riderAt(2, 1)
	must(t, e.app.Redis.ZRem(e.ctx, e.cfg.RedisPrefix+"seen", silent.id.String()).Err())
	if r := e.do("GET", "/workerz", "", nil); r.code != 503 || r.str("status") != "down" {
		t.Fatalf("%s", r.raw)
	}
	e.startWorker()
	e.readyOrder(rest, cust)
	eventually(t, 5*time.Second, "offer", func() bool { return len(e.offers(rider)) == 1 })
	eventually(t, 8*time.Second, "last processing time", func() bool {
		r := e.do("GET", "/workerz", "", nil).want(t, 200, "")
		return r.str("status") == "ok" && r.str("last_processed_at") != "" && r.body["jobs_pending"] == 1.0
	})
	e.accept(rider, e.offers(rider)[0].OfferID).want(t, 200, "")

	res, err := http.Get(e.srv.URL + "/metrics")
	must(t, err)
	defer res.Body.Close()
	lines := map[string]bool{}
	for s := bufio.NewScanner(res.Body); s.Scan(); {
		lines[s.Text()] = true
		if name, _, ok := strings.Cut(s.Text(), " "); ok {
			lines[name] = true
		}
	}
	for _, want := range []string{"dispatch_state_up 1", "dispatch_workers 1", `dispatch_offers_recent{status="ACCEPTED"} 1`, `dispatch_offers_recent{status="EXPIRED"} 0`,
		`riders{presence="online"} 1`, `riders{presence="offline"} 1`, `dispatch_messages{state="dead_letter"} 0`, `dispatch_jobs{state="overdue"} 0`,
		`location_updates_total{result="stored"}`, `offers_answered_total{answer="accepted"}`, "dispatch_latency_seconds_count"} {
		if !lines[want] {
			t.Errorf("/metrics lacks %s", want)
		}
	}
	if lines["dispatch_attempt_duration_seconds_count"] {
		t.Error("the API reports the worker's own metrics")
	}
	fams, err := prometheus.Gatherers{platform.WorkerMetrics}.Gather()
	must(t, err)
	if len(fams) < 5 {
		t.Errorf("only %d worker metrics", len(fams))
	}
}
