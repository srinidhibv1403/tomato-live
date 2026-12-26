package tests

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"tomatolive/internal/domain"
	"tomatolive/internal/events"
)

func streamPath(r actor) string { return "/api/riders/" + r.id.String() + "/offers/stream" }

// listed returns the offer ids of an offers event, or nil for other events.
func listed(ev sseEvent) (ids []string) {
	if ev.name != "offers" {
		return nil
	}
	ids = []string{}
	l, _ := ev.data["offers"].([]any)
	for _, o := range l {
		id, _ := o.(map[string]any)["offer_id"].(string)
		ids = append(ids, id)
	}
	return ids
}

func holds(n int) func(sseEvent) bool {
	return func(ev sseEvent) bool { ids := listed(ev); return ids != nil && len(ids) == n }
}

// quiet fails if anything but a heartbeat arrives within d.
func quiet(t *testing.T, ch <-chan sseEvent, d time.Duration) {
	t.Helper()
	for end := time.After(d); ; {
		select {
		case ev, open := <-ch:
			if !open || ev.name != "heartbeat" {
				t.Fatalf("unexpected event (open %t): %+v", open, ev)
			}
		case <-end:
			return
		}
	}
}

func (e *env) connected(r actor) (<-chan sseEvent, context.CancelFunc) {
	e.t.Helper()
	ch, cancel := e.subscribe(streamPath(r), r.token, "")
	if ev := <-ch; listed(ev) == nil {
		e.t.Fatalf("the first event must be the offer list: %+v", ev)
	}
	return ch, cancel
}

// subscribed waits until this process listens for offers on Redis.
func (e *env) subscribed() {
	e.t.Helper()
	eventually(e.t, 5*time.Second, "the Redis subscription", func() bool {
		n, err := e.app.Redis.PubSubNumSub(e.ctx, e.cfg.RedisPrefix+events.OffersTopic).Result()
		return err == nil && n[e.cfg.RedisPrefix+events.OffersTopic] == 1
	})
	time.Sleep(100 * time.Millisecond) // the read that follows the confirmation
}

func TestOfferStreamPushesImmediately(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	rider := e.riderAt(1, 1)
	ch, _ := e.connected(rider)
	e.subscribed()
	id := e.readyOrder(rest, cust)
	e.process(id)
	start := time.Now()
	got := listed(waitEvent(t, ch, "offer", holds(1)))[0]
	if d := time.Since(start); d > time.Second { // the regular check needs up to 5 s
		t.Fatalf("pushed after %s", d)
	}
	if poll := e.offers(rider); len(poll) != 1 || poll[0].OfferID != got || poll[0].OrderID != id {
		t.Fatalf("stream says %s, polling says %+v", got, poll)
	}
	e.accept(rider, got).want(t, 200, "")
	waitFor(t, ch, 8*time.Second, holds(0)) // answered, so it leaves the list
	e.checkInvariants()
}

// Covers a dropped connection, an offer made meanwhile, and accepting it afterwards.
func TestOfferStreamReconnect(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	rider := e.riderAt(1, 2)
	first := e.readyOrder(rest, cust)
	e.process(first)
	ch, cut := e.subscribe(streamPath(rider), rider.token, "")
	waitEvent(t, ch, "the offer made before connecting", holds(1))
	cut()

	second := e.readyOrder(rest, cust)
	e.process(second) // nobody is listening
	ch, _ = e.subscribe(streamPath(rider), rider.token, "1")
	ev := <-ch
	if ids := listed(ev); len(ids) != 2 {
		t.Fatalf("after reconnecting: %+v", ev)
	}
	for _, id := range listed(ev) {
		e.accept(rider, id).want(t, 200, "")
	}
	if n := e.count(`SELECT count(*) FROM rider_assignments WHERE rider_id = $1 AND status = 'ACTIVE'`, rider.id); n != 2 {
		t.Fatalf("%d assignments", n)
	}
	e.checkInvariants()
}

// The connection stays up but the notification never comes: the worker died
// after its commit, or Redis dropped the message.
func TestOfferStreamFindsLostNotification(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	rider := e.riderAt(1, 1)
	ch, _ := e.connected(rider)
	e.subscribed()
	order, offer := e.readyOrder(rest, cust), uuid.New()
	e.exec(`UPDATE riders SET reserved_slots = 1, offers_total = 1 WHERE id = $1`, rider.id)
	e.exec(`INSERT INTO rider_offers (id, order_id, rider_id, expires_at, decision) VALUES ($1, $2, $3, now() + interval '30 seconds', '{}')`,
		offer, order, rider.id)
	start := time.Now()
	for end := time.After(8 * time.Second); ; {
		select {
		case ev := <-ch:
			if ids := listed(ev); len(ids) == 1 && ids[0] == offer.String() {
				e.accept(rider, ids[0]).want(t, 200, "")
				return
			}
		case <-end:
			t.Fatalf("not found within %s", time.Since(start))
		}
	}
}

func TestOfferExpiresWhileDisconnected(t *testing.T) {
	e := newEnv(t, offerTTL(time.Second))
	rest, cust := e.kitchen()
	rider := e.riderAt(1, 1)
	_, cut := e.connected(rider)
	cut()
	e.process(e.readyOrder(rest, cust))
	id := e.offers(rider)[0].OfferID
	time.Sleep(1100 * time.Millisecond)
	ch, _ := e.subscribe(streamPath(rider), rider.token, "")
	if ev := <-ch; listed(ev) == nil || len(listed(ev)) != 0 {
		t.Fatalf("an expired offer was sent: %+v", ev)
	}
	e.accept(rider, id).want(t, 410, "OFFER_EXPIRED")
}

func TestOfferStreamAuthorization(t *testing.T) {
	e := newEnv(t)
	riders, rests, custs := e.actors(2, 1, 1, 1)
	path := streamPath(riders[0])
	e.do("GET", path, "", nil).want(t, 401, "UNAUTHORIZED")
	e.do("GET", path, "not-a-token", nil).want(t, 401, "UNAUTHORIZED")
	e.do("GET", path+"?access_token=not-a-token", "", nil).want(t, 401, "UNAUTHORIZED")
	for _, a := range []actor{riders[1], rests[0], custs[0]} {
		e.do("GET", path, a.token, nil).want(t, 403, "FORBIDDEN")
	}
	// A stream does not outlive the token it was opened with.
	short, err := e.tokens.IssueFor(domain.Actor{ID: riders[0].id, Role: domain.RoleRider}, 2*time.Second)
	must(t, err)
	ch, _ := e.subscribe(path, short, "")
	<-ch
	eventually(t, 4*time.Second, "the stream to end with its token", func() bool {
		select {
		case _, open := <-ch:
			return !open
		default:
			return false
		}
	})
	e.do("GET", path, short, nil).want(t, 401, "UNAUTHORIZED")
}

// Every rider gets their own offers and nobody else's, over one subscription.
func TestManyRidersStreamAtOnce(t *testing.T) {
	e := newEnv(t)
	const n = 40
	rest, cust := e.kitchen()
	riders, _, _ := e.actors(n, 0, 0, 1)
	var wg sync.WaitGroup
	got := make([]<-chan sseEvent, n)
	for i, r := range riders {
		e.ping(r, at(1))
		wg.Go(func() { got[i], _ = e.subscribe(streamPath(r), r.token, "") })
	}
	wg.Wait()
	for _, ch := range got {
		waitEvent(t, ch, "first list", holds(0))
	}
	e.subscribed()
	if e.hub.Topics() != 1 {
		t.Fatalf("%d Redis topics for %d riders", e.hub.Topics(), n)
	}
	for range n {
		wg.Go(func() { e.process(e.readyOrder(rest, cust)) })
	}
	wg.Wait()
	for i, ch := range got {
		id := listed(waitEvent(t, ch, "offer", holds(1)))[0]
		if own := e.offers(riders[i]); len(own) != 1 || own[0].OfferID != id {
			t.Fatalf("rider %d was sent %s but has %+v", i, id, own)
		}
	}
	if n := e.count(`SELECT count(*) - count(DISTINCT rider_id) FROM rider_offers`); n != 0 {
		t.Fatalf("%d offers beyond a rider's capacity", n)
	}
}

func TestOfferStreamLimitPerRider(t *testing.T) {
	e := newEnv(t)
	rider := e.riderAt(1, 1)
	oldest, _ := e.connected(rider)
	var newest <-chan sseEvent
	for range 5 {
		newest, _ = e.connected(rider)
	}
	if _, open := <-oldest; open {
		t.Fatal("the oldest of six connections should have been closed")
	}
	rest, cust := e.kitchen()
	e.subscribed()
	e.process(e.readyOrder(rest, cust))
	waitEvent(t, newest, "offer", holds(1))
}

func TestOfferStreamWithoutRedis(t *testing.T) {
	var redis *cable
	e := newEnv(t, viaRedisCable(t, &redis))
	rest, cust := e.kitchen()
	rider := e.riderAt(1, 2)
	ch, _ := e.connected(rider)
	e.subscribed()
	e.process(e.readyOrder(rest, cust))
	id := listed(waitEvent(t, ch, "offer", holds(1)))[0]

	redis.unplug()
	// A new connection gets the offer from PostgreSQL, and it can be accepted.
	again, _ := e.subscribe(streamPath(rider), rider.token, "")
	if ids := listed(waitEvent(t, again, "offer without Redis", holds(1))); ids[0] != id {
		t.Fatalf("got %v, want %s", ids, id)
	}
	e.accept(rider, id).want(t, 200, "")
	waitFor(t, ch, 8*time.Second, holds(0)) // the old stream survived and is kept current

	redis.plugIn()
	eventually(t, 10*time.Second, "pings", func() bool {
		return e.ping0(rider, map[string]any{"lat": at(1).Lat, "lng": at(1).Lng}).code == 200
	})
	e.process(e.readyOrder(rest, cust))
	waitFor(t, ch, 8*time.Second, holds(1))
}

func waitFor(t *testing.T, ch <-chan sseEvent, d time.Duration, match func(sseEvent) bool) sseEvent {
	t.Helper()
	for end := time.After(d); ; {
		select {
		case ev, open := <-ch:
			if !open {
				t.Fatal("stream closed")
			}
			if match(ev) {
				return ev
			}
		case <-end:
			t.Fatalf("nothing within %s", d)
		}
	}
}

func TestOfferStreamAcrossWorkerRestart(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	rider := e.riderAt(1, 2)
	ch, _ := e.connected(rider)
	e.subscribed()
	stop := e.startWorker()
	e.readyOrder(rest, cust)
	first := listed(waitFor(t, ch, 8*time.Second, holds(1)))[0]
	stop()
	e.accept(rider, first).want(t, 200, "")
	e.readyOrder(rest, cust) // waits for a worker
	e.startWorker()
	waitFor(t, ch, 15*time.Second, func(ev sseEvent) bool { ids := listed(ev); return len(ids) == 1 && ids[0] != first })
	e.checkInvariants()
}

func TestDuplicateOfferNotifications(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	rider := e.riderAt(1, 1)
	ch, _ := e.connected(rider)
	e.subscribed()
	e.process(e.readyOrder(rest, cust))
	id := listed(waitEvent(t, ch, "offer", holds(1)))[0]
	for range 50 {
		e.app.Notifier.Send(e.ctx, events.OffersTopic, rider.id.String())
	}
	e.app.Notifier.Send(e.ctx, events.OffersTopic, "garbage")
	quiet(t, ch, time.Second)
	var wg sync.WaitGroup
	codes := make([]int, 5)
	for i := range codes {
		wg.Go(func() { codes[i] = e.accept(rider, id).code })
	}
	wg.Wait()
	won := 0
	for _, c := range codes {
		if c == http.StatusOK {
			won++
		} else if c != http.StatusConflict {
			t.Fatalf("codes %v", codes)
		}
	}
	if won != 1 {
		t.Fatalf("%d accepts won: %v", won, codes)
	}
	e.checkInvariants()
}

func TestOfferStreamCleanupAndShutdown(t *testing.T) {
	e := newEnv(t)
	riders, _, _ := e.actors(10, 0, 0, 1)
	var cuts []context.CancelFunc
	for _, r := range riders {
		_, cut := e.connected(r)
		cuts = append(cuts, cut)
	}
	e.subscribed()
	for _, cut := range cuts {
		cut()
	}
	eventually(t, 8*time.Second, "the unused subscription to go", func() bool { return e.hub.Topics() == 0 })

	ch, _ := e.connected(riders[0])
	e.hub.Close()
	select {
	case _, open := <-ch:
		if open {
			t.Fatal("unexpected event")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the stream outlived the shutdown")
	}
	r := e.do("GET", streamPath(riders[0]), riders[0].token, nil).want(t, 503, "STREAM_UNAVAILABLE")
	if r.hdr.Get("Retry-After") == "" || !json.Valid(r.raw) {
		t.Fatalf("%v %s", r.hdr, r.raw)
	}
}
