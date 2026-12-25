package tests

import (
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"tomatolive/internal/config"
	"tomatolive/internal/support"
)

func TestNearestRiderGetsOffer(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	far, near, mid := e.riderAt(3, 2), e.riderAt(0.5, 2), e.riderAt(1.5, 2)
	e.startWorker()
	id := e.readyOrder(rest, cust)
	start := time.Now()
	eventually(t, 3*time.Second, "an offer", func() bool { return len(e.offers(near)) == 1 })
	t.Logf("offer visible %s after READY", time.Since(start))
	if e.offers(near)[0].OrderID != id || len(e.offers(mid))+len(e.offers(far)) != 0 {
		t.Fatal("the offer must go to the nearest rider only")
	}
	if n := e.count(`SELECT round(extract(epoch FROM expires_at - created_at))::int FROM rider_offers`); n != 30 {
		t.Fatalf("offer lifetime is %ds, want 30s", n)
	}
	r := e.accept(near, e.offers(near)[0].OfferID).want(t, 200, "")
	if r.str("id") != id || r.str("status") != "READY" || r.body["total"] != 500.0 || r.str("rider_id") != near.id.String() {
		t.Fatalf("accept response: %s", r.raw)
	}
}

func TestReadyDoesNotDispatchInRequest(t *testing.T) {
	e := newEnv(t) // no worker is running
	rest, cust := e.kitchen()
	e.riderAt(1, 1)
	e.readyOrder(rest, cust)
	if e.count(`SELECT count(*) FROM rider_offers`) != 0 {
		t.Fatal("the HTTP request created an offer")
	}
	if e.count(`SELECT count(*) FROM dispatch_jobs WHERE status = 'QUEUED'`) != 1 {
		t.Fatal("READY must leave a durable job")
	}
}

func TestNoRiderThenOneComesOnline(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	e.startWorker()
	id := e.readyOrder(rest, cust)
	eventually(t, 3*time.Second, "the job to wait", func() bool {
		return e.count(`SELECT count(*) FROM dispatch_jobs WHERE order_id = $1 AND status = 'WAITING'`, id) == 1
	})
	late := e.riderAt(1, 1)
	eventually(t, 8*time.Second, "an offer for the new rider", func() bool { return len(e.offers(late)) == 1 })
}

func TestExpiredOfferMovesToNextRider(t *testing.T) {
	e := newEnv(t, offerTTL(1500*time.Millisecond))
	rest, cust := e.kitchen()
	first, second := e.riderAt(0.5, 1), e.riderAt(1.5, 1)
	e.startWorker()
	id := e.readyOrder(rest, cust)
	eventually(t, 3*time.Second, "first offer", func() bool { return len(e.offers(first)) == 1 })
	stale := e.offers(first)[0].OfferID
	eventually(t, 5*time.Second, "offer to move on", func() bool { return len(e.offers(second)) == 1 })
	if len(e.offers(first)) != 0 {
		t.Fatal("the first rider still sees the expired offer")
	}
	e.accept(first, stale).want(t, 410, "OFFER_EXPIRED")
	e.accept(second, e.offers(second)[0].OfferID).want(t, 200, "")
	if got := e.do("GET", "/api/orders/"+id, cust.token, nil).str("rider_id"); got != second.id.String() {
		t.Fatalf("assigned to %s", got)
	}
	if e.count(`SELECT reserved_slots FROM riders WHERE id = $1`, first.id) != 0 {
		t.Fatal("expiry did not free the first rider's slot")
	}
	e.checkInvariants()
}

// The accept path must reject a late rider by itself, with no worker running.
func TestLateAcceptRejectedBeforeWorkerNotices(t *testing.T) {
	e := newEnv(t, offerTTL(300*time.Millisecond))
	rest, cust := e.kitchen()
	rider := e.riderAt(1, 1)
	id := e.readyOrder(rest, cust)
	if out := e.process(id); out != "offered" {
		t.Fatal(out)
	}
	offerID := e.offers(rider)[0].OfferID
	time.Sleep(400 * time.Millisecond)
	if e.count(`SELECT count(*) FROM rider_offers WHERE status = 'PENDING'`) != 1 {
		t.Fatal("test setup: the row should still say PENDING")
	}
	e.accept(rider, offerID).want(t, 410, "OFFER_EXPIRED")
}

// A request that starts in time but gets the row lock too late must also lose.
func TestAcceptThatWaitsPastExpiryIsRejected(t *testing.T) {
	e := newEnv(t, offerTTL(700*time.Millisecond))
	rest, cust := e.kitchen()
	rider := e.riderAt(1, 1)
	id := e.readyOrder(rest, cust)
	e.process(id)
	offerID := e.offers(rider)[0].OfferID
	tx, err := e.app.DB.Begin(e.ctx)
	must(t, err)
	_, err = tx.Exec(e.ctx, `SELECT 1 FROM orders WHERE id = $1 FOR UPDATE`, id)
	must(t, err)
	got := make(chan resp)
	go func() { got <- e.accept(rider, offerID) }()
	time.Sleep(900 * time.Millisecond)
	must(t, tx.Rollback(e.ctx))
	(<-got).want(t, 410, "OFFER_EXPIRED")
}

func TestOnlyOneAcceptWins(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	owner, thief := e.riderAt(0.5, 5), e.riderAt(1, 5)
	id := e.readyOrder(rest, cust)
	e.process(id)
	offerID := e.offers(owner)[0].OfferID
	var wins atomic.Int32
	var wg sync.WaitGroup
	for i := range 40 {
		wg.Go(func() {
			r := owner
			if i%2 == 1 {
				r = thief
			}
			if res := e.accept(r, offerID); res.code == 200 {
				wins.Add(1)
				if r == thief {
					t.Error("a rider accepted somebody else's offer")
				}
			}
		})
	}
	wg.Wait()
	if wins.Load() != 1 || e.count(`SELECT count(*) FROM rider_assignments`) != 1 {
		t.Fatalf("%d successful accepts", wins.Load())
	}
	e.checkInvariants()
}

// Two riders holding offers for one order cannot arise through the engine, so
// this forces the situation and shows the database still allows one winner.
func TestTwoRidersAcceptSameOrder(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	a, b := e.riderAt(0.5, 1), e.riderAt(1, 1)
	id := e.readyOrder(rest, cust)
	e.process(id)
	e.exec(`DROP INDEX one_pending_offer_per_order`)
	e.exec(`UPDATE riders SET reserved_slots = 1 WHERE id = $1`, b.id)
	e.exec(`INSERT INTO rider_offers (id, order_id, rider_id, expires_at) VALUES (gen_random_uuid(), $1, $2, now() + interval '30 seconds')`, id, b.id)
	oa, ob := e.offers(a)[0].OfferID, e.offers(b)[0].OfferID
	res := make([]resp, 2)
	var wg sync.WaitGroup
	wg.Go(func() { res[0] = e.accept(a, oa) })
	wg.Go(func() { res[1] = e.accept(b, ob) })
	wg.Wait()
	if (res[0].code == 200) == (res[1].code == 200) {
		t.Fatalf("want exactly one winner, got %d and %d", res[0].code, res[1].code)
	}
	for _, r := range res {
		if r.code != 200 {
			r.want(t, 409, "ORDER_ALREADY_ASSIGNED")
		}
	}
}

func TestManyWorkersSameOrder(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	for i := range 5 {
		e.riderAt(0.5+float64(i)/4, 2)
	}
	id := e.readyOrder(rest, cust)
	var offered atomic.Int32
	var wg sync.WaitGroup
	for range 40 {
		wg.Go(func() {
			if e.process(id) == "offered" {
				offered.Add(1)
			}
		})
	}
	wg.Wait()
	if offered.Load() != 1 || e.count(`SELECT count(*) FROM rider_offers`) != 1 || e.count(`SELECT sum(reserved_slots) FROM riders`) != 1 {
		t.Fatalf("%d offers created by racing workers", offered.Load())
	}
}

func TestOrdersCompeteForLastSlot(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	rider := e.riderAt(0.5, 1)
	ids := make([]string, 10)
	for i := range ids {
		ids[i] = e.readyOrder(rest, cust)
	}
	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Go(func() { e.process(id) })
	}
	wg.Wait()
	if n := len(e.offers(rider)); n != 1 {
		t.Fatalf("rider with one slot holds %d offers", n)
	}
	// The database itself refuses over-commitment, whatever the code does.
	if _, err := e.app.DB.Exec(e.ctx, `UPDATE riders SET reserved_slots = capacity + 1 WHERE id = $1`, rider.id); err == nil {
		t.Fatal("CHECK constraint is missing")
	}
	if _, err := e.app.DB.Exec(e.ctx, `UPDATE riders SET reserved_slots = -1 WHERE id = $1`, rider.id); err == nil {
		t.Fatal("negative capacity is possible")
	}
	e.checkInvariants()
}

func TestRejectAndCancelReleaseCapacity(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	first, second := e.riderAt(0.5, 1), e.riderAt(1, 1)
	id := e.readyOrder(rest, cust)
	e.process(id)
	o := e.offers(first)[0].OfferID
	reject := "/api/riders/" + first.id.String() + "/offers/" + o + "/reject"
	e.do("POST", reject, first.token, nil).want(t, 200, "")
	e.do("POST", reject, first.token, nil).want(t, 409, "OFFER_NOT_PENDING")
	e.process(id)
	if len(e.offers(second)) != 1 || len(e.offers(first)) != 0 {
		t.Fatal("rejection must move the order to the next rider")
	}
	pending := e.offers(second)[0].OfferID
	e.status(rest, id, "CANCELLED").want(t, 200, "")
	e.accept(second, pending).want(t, 409, "OFFER_NOT_PENDING")
	if e.count(`SELECT sum(reserved_slots) FROM riders`) != 0 {
		t.Fatal("slots leaked")
	}
	if out := e.process(id); out != "not_needed" {
		t.Fatalf("a cancelled order was dispatched: %s", out)
	}
	e.checkInvariants()
}

// A worker takes the message and dies before acknowledging it.
func TestWorkerCrashRecovery(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	rider := e.riderAt(1, 1)
	id := e.readyOrder(rest, cust)
	stream := e.cfg.RedisPrefix + "stream:dispatch"
	must(t, e.app.Redis.XGroupCreateMkStream(e.ctx, stream, "dispatchers", "0").Err())
	got, err := e.app.Redis.XReadGroup(e.ctx, &redis.XReadGroupArgs{Group: "dispatchers", Consumer: "crashed", Streams: []string{stream, ">"}, Count: 1}).Result()
	must(t, err)
	if got[0].Messages[0].Values["order_id"] != id {
		t.Fatal("unexpected message")
	}
	// Park the scheduler's own timer so only message recovery can help.
	e.exec(`UPDATE dispatch_jobs SET next_attempt_at = now() + interval '1 hour'`)
	e.startWorker()
	eventually(t, 5*time.Second, "the message to be reclaimed", func() bool { return len(e.offers(rider)) == 1 })
}

// Redis loses the whole queue; PostgreSQL still knows what is owed.
func TestQueueLossRecovery(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	rider := e.riderAt(1, 1)
	e.readyOrder(rest, cust)
	must(t, e.app.Redis.Del(e.ctx, e.cfg.RedisPrefix+"stream:dispatch").Err())
	e.startWorker()
	eventually(t, 8*time.Second, "the scheduler to rebuild the queue", func() bool { return len(e.offers(rider)) == 1 })
}

func TestPoisonMessageIsDeadLettered(t *testing.T) {
	e := newEnv(t)
	e.startWorker()
	must(t, e.app.Redis.XAdd(e.ctx, &redis.XAddArgs{Stream: e.cfg.RedisPrefix + "stream:dispatch", Values: []any{"order_id", "garbage"}}).Err())
	eventually(t, 5*time.Second, "dead letter", func() bool {
		_, dead, err := e.app.Queue.Stats(e.ctx)
		must(t, err)
		return dead == 1
	})
}

func TestBatchingPrefersCompatibleRider(t *testing.T) {
	e := newEnv(t, func(c *config.Config, _ *support.Provider) { c.Strategy = "scored" })
	rest, cust := e.kitchen()
	e.exec(`UPDATE customers SET default_lat = $2, default_lng = $3 WHERE id = $1`, cust.id, at(-2).Lat, at(-2).Lng)
	busy := e.riderAt(0.50, 2)
	id := e.readyOrder(rest, cust)
	e.process(id)
	e.accept(busy, e.offers(busy)[0].OfferID).want(t, 200, "")
	e.riderAt(0.49, 2) // idle and marginally closer
	e.process(e.readyOrder(rest, cust))
	if len(e.offers(busy)) != 1 {
		t.Fatal("same pickup and same drop-off should be batched onto the rider already going there")
	}
	if e.count(`SELECT count(*) FROM rider_offers WHERE (decision->'chosen'->>'batched')::bool`) != 1 {
		t.Fatal("batching is not recorded in the decision")
	}
}

// The same wake-up delivered many times, to several workers, makes one offer.
func TestDuplicateQueueMessages(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	for range 3 {
		e.riderAt(1, 2)
	}
	id := e.readyOrder(rest, cust)
	for range 50 {
		must(t, e.app.Queue.Enqueue(e.ctx, uuid.MustParse(id)))
	}
	e.startWorker()
	e.startWorker()
	eventually(t, 8*time.Second, "all duplicates to be acknowledged", func() bool {
		lag, err := e.app.Redis.XInfoGroups(e.ctx, e.cfg.RedisPrefix+"stream:dispatch").Result()
		must(t, err)
		return len(lag) == 1 && lag[0].Lag == 0 && lag[0].Pending == 0
	})
	if n := e.count(`SELECT count(*) FROM rider_offers`); n != 1 {
		t.Fatalf("%d offers from duplicated messages", n)
	}
	e.checkInvariants()
}

// Cancelling races with dispatching and with accepting. Whoever wins, a
// cancelled order keeps no offer, no rider and no reserved slot.
func TestCancelRacesDispatchAndAccept(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	rider := e.riderAt(1, 20)
	var wg sync.WaitGroup
	for range 15 {
		wg.Go(func() {
			id := e.readyOrder(rest, cust)
			var race sync.WaitGroup
			race.Go(func() { e.process(id) })
			race.Go(func() { e.process(id) })
			race.Go(func() {
				for _, o := range e.offers(rider) {
					if o.OrderID == id {
						e.accept(rider, o.OfferID)
					}
				}
			})
			race.Go(func() { e.status(rest, id, "CANCELLED").want(t, 200, "") })
			race.Wait()
		})
	}
	wg.Wait()
	if n := e.count(`SELECT (SELECT count(*) FROM rider_offers WHERE status = 'PENDING') +
		(SELECT count(*) FROM rider_assignments WHERE status = 'ACTIVE') + (SELECT sum(reserved_slots) FROM riders)`); n != 0 {
		t.Fatalf("%d offers, assignments or slots survived cancellation", n)
	}
	e.checkInvariants()
}

// A rider who disappears while holding an offer loses it at expiry; the order
// moves on and the slot comes back.
func TestRiderGoesOfflineWhileOfferPending(t *testing.T) {
	e := newEnv(t, offerTTL(time.Second))
	rest, cust := e.kitchen()
	gone, next := e.riderAt(0.5, 1), e.riderAt(1.5, 1)
	e.startWorker()
	e.readyOrder(rest, cust)
	eventually(t, 3*time.Second, "first offer", func() bool { return len(e.offers(gone)) == 1 })
	must(t, e.app.Redis.Del(e.ctx, e.cfg.RedisPrefix+"hb:"+gone.id.String()).Err())
	eventually(t, 5*time.Second, "offer to move on", func() bool { return len(e.offers(next)) == 1 })
	if e.count(`SELECT reserved_slots FROM riders WHERE id = $1`, gone.id) != 0 {
		t.Fatal("the offline rider's slot was not released")
	}
	e.checkInvariants()
}

func TestWorkerHealth(t *testing.T) {
	e := newEnv(t)
	e.do("GET", "/workerz", "", nil).want(t, 503, "")
	e.do("HEAD", "/readyz", "", nil).want(t, 200, "") // the API itself stays ready
	e.startWorker()
	eventually(t, 3*time.Second, "worker heartbeat", func() bool {
		r := e.do("GET", "/workerz", "", nil)
		return r.code == 200 && r.body["workers"] == 1.0 && r.body["dead_letters"] == 0.0
	})
}

// Stress: 3 workers, 25 riders, 120 orders, and riders who accept, reject,
// ignore, double-click and try to steal offers, while some orders get cancelled.
func TestConcurrencyStress(t *testing.T) {
	// Offers live about as long as a rider's reaction time, so many accepts race
	// against expiry.
	e := newEnv(t, offerTTL(120*time.Millisecond), func(c *config.Config, _ *support.Provider) {
		c.RiderCooldown = 500 * time.Millisecond
		c.DBMaxConns = 40
	})
	riders, rests, custs := e.actors(25, 4, 20, 2)
	for range 3 {
		e.startWorker()
	}
	const total = 120
	accepted := sync.Map{} // order id -> *atomic.Int32
	stop := make(chan struct{})
	var bg, wg sync.WaitGroup
	for _, r := range riders {
		bg.Go(func() {
			for {
				select {
				case <-stop:
					return
				case <-time.After(time.Duration(30+rand.IntN(60)) * time.Millisecond):
				}
				for _, o := range e.offers(r) {
					switch rand.IntN(10) {
					case 0: // ignore: the offer expires
					case 1:
						e.do("POST", "/api/riders/"+r.id.String()+"/offers/"+o.OfferID+"/reject", r.token, nil)
					default:
						var race sync.WaitGroup
						for range 3 {
							race.Go(func() {
								if e.accept(r, o.OfferID).code == 200 {
									n, _ := accepted.LoadOrStore(o.OrderID, &atomic.Int32{})
									n.(*atomic.Int32).Add(1)
								}
							})
						}
						race.Go(func() { e.accept(riders[rand.IntN(len(riders))], o.OfferID) })
						race.Wait()
						bg.Go(func() {
							time.Sleep(time.Duration(rand.IntN(300)) * time.Millisecond)
							e.status(r, o.OrderID, "PICKED_UP")
							e.status(r, o.OrderID, "DELIVERED")
						})
					}
				}
			}
		})
	}
	bg.Go(func() { // watch the invariants while everything is in motion
		for {
			select {
			case <-stop:
				return
			case <-time.After(200 * time.Millisecond):
				e.checkInvariants()
			}
		}
	})
	for i := range total {
		wg.Go(func() {
			rest, cust := rests[i%len(rests)], custs[i%len(custs)]
			id := e.readyOrder(rest, cust)
			if i%10 == 0 {
				time.Sleep(time.Duration(rand.IntN(500)) * time.Millisecond)
				e.status(rest, id, "CANCELLED") // may legally lose against pickup
			}
		})
	}
	wg.Wait()
	eventually(t, 45*time.Second, "all orders to finish", func() bool {
		return e.count(`SELECT count(*) FROM orders WHERE status NOT IN ('DELIVERED','CANCELLED')`) == 0
	})
	close(stop)
	bg.Wait()

	accepted.Range(func(id, n any) bool {
		if c := n.(*atomic.Int32).Load(); c != 1 && e.count(`SELECT count(*) FROM rider_assignments WHERE order_id::text = $1 AND status <> 'CANCELLED'`, id) > 1 || c > 1 {
			t.Errorf("order %v was accepted %d times", id, c)
		}
		return true
	})
	if n := e.count(`SELECT count(*) FROM riders WHERE reserved_slots <> 0`); n != 0 {
		t.Errorf("%d riders leaked capacity", n)
	}
	e.checkInvariants()
	t.Logf("delivered=%d cancelled=%d offers=%d expired=%d rejected=%d",
		e.count(`SELECT count(*) FROM orders WHERE status = 'DELIVERED'`), e.count(`SELECT count(*) FROM orders WHERE status = 'CANCELLED'`),
		e.count(`SELECT count(*) FROM rider_offers`), e.count(`SELECT count(*) FROM rider_offers WHERE status = 'EXPIRED'`),
		e.count(`SELECT count(*) FROM rider_offers WHERE status = 'REJECTED'`))
}
