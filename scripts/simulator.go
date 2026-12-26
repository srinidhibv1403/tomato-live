// Command simulator drives a running Tomato Live deployment end to end through
// its public API only, then audits the result from the outside.
//
//	go run ./scripts/simulator.go -url http://localhost:8080 -riders 100 -orders 300 -duration 2m
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	base     = flag.String("url", "http://localhost:8080", "API base URL")
	secret   = flag.String("secret", os.Getenv("PAYMENT_WEBHOOK_SECRET"), "payment webhook secret (default: $PAYMENT_WEBHOOK_SECRET)")
	prep     = flag.Duration("prep", 4*time.Second, "average kitchen time between ACCEPTED and READY")
	report   = flag.String("report", "", "also write the results as Markdown to this file")
	nRiders  = flag.Int("riders", 100, "riders")
	nRests   = flag.Int("restaurants", 10, "restaurants")
	nCust    = flag.Int("customers", 100, "customers")
	nOrders  = flag.Int("orders", 300, "orders")
	capacity = flag.Int("capacity", 2, "orders a rider can carry")
	duration = flag.Duration("duration", 2*time.Minute, "period over which orders are created")
	settle   = flag.Duration("settle", 75*time.Second, "how long to wait for stragglers afterwards")
	ping     = flag.Duration("ping", 5*time.Second, "location ping interval")
	poll     = flag.Duration("poll", 500*time.Millisecond, "offer poll interval, also used while a stream is down")
	stream   = flag.Bool("stream", true, "receive offers over SSE; false polls for them")
	drop     = flag.Duration("drop", 0, "average time after which a rider loses its stream and reconnects (0: never)")
	seenLog  = flag.String("seen", "", "write when each offer was first seen to this file (offer id, unix microseconds)")
	carry    = flag.Duration("carry", 8*time.Second, "simulated time from pickup to delivery")
	ignore   = flag.Float64("ignore", 0.05, "probability that a rider lets an offer expire")
	lat      = flag.Float64("lat", 12.9716, "centre latitude")
	lng      = flag.Float64("lng", 77.5946, "centre longitude")
)

// HTTP/1.1 only: with HTTP/2 all simulated devices would share one connection,
// and a single network fault would hit every one of them at once.
var client = &http.Client{Timeout: 20 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 200, MaxConnsPerHost: 200, Protocols: http1()}}

// Streams stay open, so they get no overall timeout and do not use up the
// connections of ordinary requests.
var streams = &http.Client{Transport: &http.Transport{ResponseHeaderTimeout: 20 * time.Second, Protocols: http1()}}

func http1() *http.Protocols {
	p := new(http.Protocols)
	p.SetHTTP1(true)
	return p
}

type actor struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

type orderView struct {
	ID          string          `json:"id"`
	Status      string          `json:"status"`
	Total       json.RawMessage `json:"total"`
	Pickup      point           `json:"pickup"`
	Dropoff     point           `json:"dropoff"`
	RiderID     *string         `json:"rider_id"`
	ReadyAt     *time.Time      `json:"ready_at"`
	AssignedAt  *time.Time      `json:"assigned_at"`
	DeliveredAt *time.Time      `json:"delivered_at"`
}

type point struct {
	Lat float64 `json:"lat"`
	Lng float64 `json:"lng"`
}

// stats is what the simulator observed as a client.
type stats struct {
	sync.Mutex
	created   map[string]actor           // order -> customer
	accepts   map[string]map[string]bool // order -> riders told "you got it"
	unsure    map[string]string          // order -> rider whose accept got no answer at all
	load      map[string]int             // rider -> orders carried right now
	overload  int
	seen      map[string]time.Time // offers noticed
	stranger  string               // token of a customer who never orders
	ignored   map[string]bool
	errors    map[string]int
	pings     int
	latencies []time.Duration

	ready, calls, failedCalls         int
	replays, replaysApplied           int // duplicate webhooks sent, and wrongly applied
	snoops, snoopsAllowed             int // attempts to track somebody else's order
	late, lateAccepted                int // accepts sent after expiry
	accepted, rejected                int // answers to accepts sent in time
	healthChecks, workerDown, maxLate int
	maxUnacked, dispatchErrors, dead  int
	lost                              int // requests that got no answer and were sent again
	polls, opened, cuts, reopened     int // offer requests; streams opened, lost, and opened again
	streamErrors                      int // failed attempts to open a stream
}

// count records one API call for the error rate. Deliberate misuse (replays,
// snooping, late accepts) is judged separately.
func (s *stats) count(err error) {
	s.Lock()
	defer s.Unlock()
	if s.calls++; err != nil {
		s.failedCalls++
	}
}

func (s *stats) fail(what string, err error) {
	s.Lock()
	defer s.Unlock()
	s.errors[what+": "+err.Error()]++
}

func call(ctx context.Context, method, path, token string, body, out any, hdr ...string) error {
	var raw []byte
	switch b := body.(type) {
	case nil:
	case []byte:
		raw = b
	default:
		raw, _ = json.Marshal(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(*base, "/")+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		return err
	}
	if res.StatusCode >= 300 {
		var e struct {
			Error struct{ Code string }
		}
		_ = json.Unmarshal(b, &e)
		return fmt.Errorf("HTTP %d %s", res.StatusCode, e.Error.Code)
	}
	if out != nil {
		return json.Unmarshal(b, out)
	}
	return nil
}

// call is an ordinary request that is expected to succeed. Like a real app it
// tries again when the connection fails, but never when the server answered.
func (s *stats) call(ctx context.Context, method, path, token string, body, out any, hdr ...string) error {
	_, err := s.try(ctx, method, path, token, body, out, hdr...)
	if ctx.Err() == nil {
		s.count(err)
	}
	return err
}

func (s *stats) try(ctx context.Context, method, path, token string, body, out any, hdr ...string) (retried bool, err error) {
	for n := 1; ; n++ {
		err = call(ctx, method, path, token, body, out, hdr...)
		var lost *url.Error
		if n == 5 || ctx.Err() != nil || !errors.As(err, &lost) {
			return n > 1, err
		}
		s.Lock()
		s.lost++
		s.Unlock()
		time.Sleep(time.Duration(n) * 500 * time.Millisecond)
	}
}

// change is call for requests that move an order along. If the connection broke
// after the server had committed, the retry is refused; reading the order then
// shows that the first attempt counted.
func (s *stats) change(ctx context.Context, path, token string, body any, order string, done func(orderView) bool) (orderView, error) {
	var o orderView
	retried, err := s.try(ctx, "POST", path, token, body, &o)
	if err != nil && retried {
		if _, e := s.try(ctx, "GET", "/api/orders/"+order, token, nil, &o); e == nil && done(o) {
			err = nil
		}
	}
	if ctx.Err() == nil {
		s.count(err)
	}
	return o, err
}

func sign(body []byte) string {
	ts := fmt.Sprint(time.Now().Unix())
	m := hmac.New(sha256.New, []byte(*secret))
	fmt.Fprintf(m, "%s.%s", ts, body)
	return "t=" + ts + ",v1=" + hex.EncodeToString(m.Sum(nil))
}

func main() {
	flag.Parse()
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "simulator:", err)
		os.Exit(1)
	}
}

func run() error {
	if *secret == "" {
		return fmt.Errorf("set PAYMENT_WEBHOOK_SECRET or pass -secret")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var actors struct{ Riders, Restaurants, Customers []actor }
	if err := call(ctx, "POST", "/api/eval/actors", "", map[string]any{"riders": *nRiders, "restaurants": *nRests, "customers": *nCust + 1,
		"near": map[string]float64{"lat": *lat, "lng": *lng}, "rider_capacity": *capacity}, &actors); err != nil {
		return fmt.Errorf("create actors: %w", err)
	}
	fmt.Printf("%d riders, %d restaurants, %d customers; %d orders over %s\n", *nRiders, *nRests, *nCust, *nOrders, *duration)
	st := &stats{created: map[string]actor{}, accepts: map[string]map[string]bool{}, unsure: map[string]string{}, load: map[string]int{},
		seen: map[string]time.Time{}, ignored: map[string]bool{}, errors: map[string]int{}}

	last := len(actors.Customers) - 1
	st.stranger, actors.Customers = actors.Customers[last].Token, actors.Customers[:last]

	var riders, orders sync.WaitGroup
	riders.Go(func() { watch(ctx, st) })
	for _, r := range actors.Riders {
		riders.Go(func() { ride(ctx, st, r) })
	}
	gap := *duration / time.Duration(max(*nOrders, 1))
	for i := range *nOrders {
		rest, cust := actors.Restaurants[i%len(actors.Restaurants)], actors.Customers[i%len(actors.Customers)]
		orders.Go(func() { place(ctx, st, rest, cust, fmt.Sprintf("sim-%d-%d", time.Now().UnixNano(), i)) })
		time.Sleep(gap)
	}
	orders.Wait()

	// Give the last orders time to be assigned and delivered.
	for end := time.Now().Add(*settle); time.Now().Before(end); time.Sleep(time.Second) {
		st.Lock()
		busy, waiting := len(st.accepts) < len(st.created), 0
		for _, n := range st.load {
			busy = busy || n > 0
		}
		for _, ign := range st.ignored { // wait for their late accepts too
			if ign {
				waiting++
			}
		}
		busy = busy || waiting > st.late
		st.Unlock()
		if !busy {
			break
		}
	}
	cancel()
	riders.Wait()
	return summarize(st)
}

// place takes one order through payment and the kitchen.
func place(ctx context.Context, st *stats, rest, cust actor, key string) {
	var o orderView
	body := map[string]any{"restaurant_id": rest.ID, "items": []any{map[string]any{"name": "Masala Dosa", "quantity": 1 + rand.IntN(3), "price": 120}}}
	if err := st.call(ctx, "POST", "/api/orders", cust.Token, body, &o, "Idempotency-Key", key); err != nil {
		st.fail("create order", err)
		return
	}
	st.Lock()
	st.created[o.ID] = cust
	st.Unlock()
	hook := fmt.Appendf(nil, `{"id":"evt-%s","type":"payment.succeeded","data":{"order_id":"%s","amount":%s}}`, key, o.ID, o.Total)
	if err := st.call(ctx, "POST", "/api/payments/webhook", "", hook, nil, "X-Signature", sign(hook)); err != nil {
		st.fail("webhook", err)
		return
	}
	if rand.IntN(10) == 0 {
		misuse(ctx, st, o.ID, hook)
	}
	for _, s := range []string{"ACCEPTED", "READY"} {
		if s == "READY" { // the kitchen takes between half and one and a half times -prep
			time.Sleep(*prep/2 + rand.N(*prep+1))
		}
		if _, err := st.change(ctx, "/api/orders/"+o.ID+"/status", rest.Token, map[string]string{"status": s}, o.ID, reached(s)); err != nil {
			st.fail(s, err)
			return
		}
	}
	st.Lock()
	st.ready++
	st.Unlock()
}

// reached reports whether an order is in the given state or past it.
func reached(status string) func(orderView) bool {
	flow := []string{"PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED"}
	return func(o orderView) bool { return slices.Index(flow, o.Status) >= slices.Index(flow, status) }
}

// misuse replays the payment and tries to track the order as another customer.
func misuse(ctx context.Context, st *stats, order string, hook []byte) {
	var again struct{ Duplicate bool }
	err := call(ctx, "POST", "/api/payments/webhook", "", hook, &again, "X-Signature", sign(hook))
	snoop := call(ctx, "GET", "/api/orders/"+order+"/track", st.stranger, nil, nil)
	st.Lock()
	defer st.Unlock()
	st.replays++
	if err == nil && !again.Duplicate {
		st.replaysApplied++
	}
	st.snoops++
	if snoop == nil {
		st.snoopsAllowed++
	}
}

// watch samples the worker's public health endpoint.
func watch(ctx context.Context, st *stats) {
	t := time.NewTicker(3 * time.Second)
	defer t.Stop()
	for {
		var h struct {
			Workers int
			Errors  int `json:"dispatch_errors"`
			Overdue int `json:"jobs_overdue"`
			Unacked int `json:"messages_unacked"`
			Dead    int `json:"dead_letters"`
		}
		err := call(ctx, "GET", "/workerz", "", nil, &h)
		if ctx.Err() != nil {
			return
		}
		st.Lock()
		st.healthChecks++
		if err != nil || h.Workers == 0 {
			st.workerDown++
		} else {
			st.maxLate, st.maxUnacked = max(st.maxLate, h.Overdue), max(st.maxUnacked, h.Unacked)
			st.dispatchErrors, st.dead = max(st.dispatchErrors, h.Errors), max(st.dead, h.Dead)
		}
		st.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// acceptLate answers an ignored offer after it has expired. It must fail.
func acceptLate(ctx context.Context, st *stats, r actor, offer string) {
	select {
	case <-ctx.Done():
		return
	case <-time.After(31 * time.Second):
	}
	err := call(ctx, "POST", "/api/riders/"+r.ID+"/offers/"+offer+"/accept", r.Token, nil, nil)
	if ctx.Err() != nil {
		return
	}
	st.Lock()
	defer st.Unlock()
	st.late++
	if err == nil {
		st.lateAccepted++
	}
}

// ride moves one rider around, pings, and accepts and delivers offers.
func ride(ctx context.Context, st *stats, r actor) {
	path := "/api/riders/" + r.ID
	a := rand.Float64() * 2 * math.Pi
	d := 0.02 * math.Sqrt(rand.Float64())
	pos := point{*lat + d*math.Sin(a), *lng + d*math.Cos(a)}
	var route route
	// Random phase, so 100 riders do not ping in lockstep.
	select {
	case <-ctx.Done():
		return
	case <-time.After(rand.N(*poll)):
	}
	pings, polls := time.NewTicker(*ping), time.NewTicker(*poll)
	var pushed chan []offer
	var live atomic.Bool
	if *stream {
		pushed = make(chan []offer)
	}
	defer pings.Stop()
	defer polls.Stop()
	took, again := map[string]bool{}, false
	var trips sync.WaitGroup
	defer trips.Wait()
	sendPing := func() {
		pos = route.advance(pos)
		if err := st.call(ctx, "POST", path+"/location", r.Token, map[string]any{"lat": pos.Lat, "lng": pos.Lng, "timestamp": time.Now().UnixMilli()}, nil); err != nil {
			if ctx.Err() == nil {
				st.fail("location", err)
			}
			return
		}
		st.Lock()
		st.pings++
		st.Unlock()
	}
	sendPing()
	if *stream {
		trips.Go(func() { listen(ctx, st, r, pushed, &live) })
	}
	for {
		var in struct{ Offers []offer }
		select {
		case <-ctx.Done():
			return
		case <-pings.C:
			sendPing()
			continue
		case in.Offers = <-pushed:
		case <-polls.C:
			if live.Load() && !again {
				continue // polling is only the fallback
			}
			again = false
			st.Lock()
			st.polls++
			st.Unlock()
			if err := st.call(ctx, "GET", path+"/offers", r.Token, nil, &in); err != nil {
				if ctx.Err() == nil {
					st.fail("offers", err)
				}
				continue
			}
		}
		for _, o := range in.Offers {
			if took[o.OfferID] {
				continue // a list can repeat an offer
			}
			st.Lock()
			if st.seen[o.OfferID].IsZero() {
				st.seen[o.OfferID] = time.Now()
				st.ignored[o.OfferID] = rand.Float64() < *ignore
				if st.ignored[o.OfferID] {
					trips.Go(func() { acceptLate(ctx, st, r, o.OfferID) })
				}
			}
			skip := st.ignored[o.OfferID]
			st.Unlock()
			if skip {
				continue
			}
			mine := func(v orderView) bool { return v.RiderID != nil && *v.RiderID == r.ID }
			view, err := st.change(ctx, path+"/offers/"+o.OfferID+"/accept", r.Token, nil, o.OrderID, mine)
			if err != nil {
				again = true // a stream does not repeat an offer whose accept failed
				if ctx.Err() == nil {
					st.fail("accept", err)
					st.Lock()
					var lost *url.Error
					if errors.As(err, &lost) { // the server may have committed it
						st.unsure[o.OrderID] = r.ID
					} else {
						st.rejected++
					}
					st.Unlock()
				}
				continue
			}
			st.Lock()
			if st.accepts[o.OrderID] == nil {
				st.accepts[o.OrderID] = map[string]bool{}
			}
			st.accepts[o.OrderID][r.ID] = true
			took[o.OfferID] = true
			st.accepted++
			if st.load[r.ID]++; st.load[r.ID] > *capacity {
				st.overload++
			}
			st.Unlock()
			route.add(view.Pickup, view.Dropoff)
			trips.Go(func() { deliver(ctx, st, r, o.OrderID) })
		}
	}
}

type offer struct {
	OfferID string `json:"offer_id"`
	OrderID string `json:"order_id"`
}

// listen keeps a rider's stream open as an app would: when it ends or cannot be
// opened, it is opened again after a pause, and live tells ride to poll until then.
func listen(ctx context.Context, st *stats, r actor, out chan<- []offer, live *atomic.Bool) {
	for again := false; ctx.Err() == nil; again = true {
		one, cancel := context.WithCancel(ctx)
		if *drop > 0 {
			time.AfterFunc(*drop/2+rand.N(*drop), cancel)
		}
		err := receive(one, st, r, again, out, live)
		live.Store(false)
		cancel()
		if ctx.Err() != nil {
			return
		}
		st.Lock()
		if err != nil {
			st.streamErrors++
			st.errors["offer stream: "+err.Error()]++
		} else {
			st.cuts++
		}
		st.Unlock()
		select {
		case <-ctx.Done():
		case <-time.After(time.Second + rand.N(2*time.Second)): // what the server's "retry" asks for
		}
	}
}

// receive reads one stream until it ends. It returns an error if it never opened.
func receive(ctx context.Context, st *stats, r actor, again bool, out chan<- []offer, live *atomic.Bool) error {
	req, err := http.NewRequestWithContext(ctx, "GET", strings.TrimRight(*base, "/")+"/api/riders/"+r.ID+"/offers/stream", nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+r.Token)
	res, err := streams.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil // cut on purpose while connecting
		}
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d", res.StatusCode)
	}
	event := ""
	for lines := bufio.NewScanner(res.Body); lines.Scan(); {
		if name, ok := strings.CutPrefix(lines.Text(), "event: "); ok {
			event = name
		}
		data, ok := strings.CutPrefix(lines.Text(), "data: ")
		if !ok || event != "offers" {
			continue
		}
		var in struct{ Offers []offer }
		if err := json.Unmarshal([]byte(data), &in); err != nil {
			return err
		}
		if !live.Swap(true) {
			st.Lock()
			if st.opened++; again {
				st.reopened++
			}
			st.Unlock()
		}
		select {
		case out <- in.Offers:
		case <-ctx.Done():
		}
	}
	return nil
}

// route is the rider's list of stops. Only ride's goroutine touches it.
type route struct{ stops []point }

func (r *route) add(p ...point) { r.stops = append(r.stops, p...) }

// advance moves up to about 250 m towards the next stop (time runs faster than
// in reality here), or wanders about 30 m when there is nothing to do.
func (r *route) advance(p point) point {
	if len(r.stops) == 0 {
		return point{p.Lat + (rand.Float64()-0.5)*0.0006, p.Lng + (rand.Float64()-0.5)*0.0006}
	}
	const step = 0.00225
	to := r.stops[0]
	d := math.Hypot(to.Lat-p.Lat, to.Lng-p.Lng)
	if d <= step {
		r.stops = r.stops[1:]
		return to
	}
	return point{p.Lat + (to.Lat-p.Lat)*step/d, p.Lng + (to.Lng-p.Lng)*step/d}
}

func deliver(ctx context.Context, st *stats, r actor, order string) {
	for i, s := range []string{"PICKED_UP", "DELIVERED"} {
		wait := *carry / 2
		if i == 1 {
			wait = *carry
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		if s == "DELIVERED" {
			// Count the slot as free just before the server frees it, so that an
			// offer made in between is not mistaken for an overload.
			st.Lock()
			st.load[r.ID]--
			st.Unlock()
		}
		if _, err := st.change(ctx, "/api/orders/"+order+"/status", r.Token, map[string]string{"status": s}, order, reached(s)); err != nil {
			st.fail(s, err)
			return
		}
	}
}

// summarize re-reads every order from the API, so the verdict rests on server
// state as well as on what riders were told.
func summarize(st *stats) error {
	ctx := context.Background()
	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, 20)
	assigned, delivered, mismatched := 0, 0, 0
	for id, cust := range st.created {
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			var o orderView
			if err := st.call(ctx, "GET", "/api/orders/"+id, cust.Token, nil, &o); err != nil {
				st.fail("audit", err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if o.RiderID == nil {
				return
			}
			assigned++
			if o.DeliveredAt != nil {
				delivered++
			}
			if o.ReadyAt != nil && o.AssignedAt != nil {
				st.latencies = append(st.latencies, o.AssignedAt.Sub(*o.ReadyAt))
			}
			if !st.accepts[id][*o.RiderID] && st.unsure[id] != *o.RiderID {
				mismatched++
			}
		})
	}
	wg.Wait()
	duplicates := 0
	for _, rs := range st.accepts {
		if len(rs) > 1 {
			duplicates++
		}
	}
	slices.Sort(st.latencies)
	var sum time.Duration
	over := 0
	for _, l := range st.latencies {
		sum += l
		if l >= 30*time.Second {
			over++
		}
	}
	pct := func(p float64) time.Duration {
		if len(st.latencies) == 0 {
			return 0
		}
		return st.latencies[int(math.Ceil(p*float64(len(st.latencies))))-1].Round(time.Millisecond)
	}
	ratio := func(a, b int) string {
		if b == 0 {
			return "n/a"
		}
		return fmt.Sprintf("%.2f%% (%d of %d)", 100*float64(a)/float64(b), a, b)
	}
	rows := [][2]string{
		{"Orders created", fmt.Sprint(len(st.created))},
		{"Orders marked READY", fmt.Sprint(st.ready)},
		{"Orders assigned", fmt.Sprint(assigned)},
		{"Orders unassigned", fmt.Sprint(len(st.created) - assigned)},
		{"Orders delivered", fmt.Sprint(delivered)},
		{"Dispatch latency, average", fmt.Sprint((sum / time.Duration(max(len(st.latencies), 1))).Round(time.Millisecond))},
		{"Dispatch latency, P50", fmt.Sprint(pct(.5))},
		{"Dispatch latency, P95", fmt.Sprint(pct(.95))},
		{"Dispatch latency, P99", fmt.Sprint(pct(.99))},
		{"Dispatch latency, maximum", fmt.Sprint(pct(1))},
		{"Orders that waited out an expired offer (30 s or more)", fmt.Sprint(over)},
		{"Offers received by riders", fmt.Sprint(len(st.seen))},
		{"Offer acceptance rate", ratio(st.accepted, len(st.seen))},
		{"Offers left to expire on purpose", fmt.Sprint(st.late)},
		{"Late accept attempts / wrongly accepted", fmt.Sprintf("%d / %d", st.late, st.lateAccepted)},
		{"In-time accepts refused", fmt.Sprint(st.rejected)},
		{"Accepts whose answer was lost with the connection", fmt.Sprint(len(st.unsure))},
		{"Duplicate assignments", fmt.Sprint(duplicates)},
		{"Rider capacity violations", fmt.Sprint(st.overload)},
		{"Payment replays / applied twice", fmt.Sprintf("%d / %d", st.replays, st.replaysApplied)},
		{"Foreign tracking attempts / allowed", fmt.Sprintf("%d / %d", st.snoops, st.snoopsAllowed)},
		{"Server and client disagree on the rider", fmt.Sprint(mismatched)},
		{"Requests polling for offers", fmt.Sprint(st.polls)},
		{"Offer streams opened / failed to open", fmt.Sprintf("%d / %d", st.opened, st.streamErrors)},
		{"Offer streams lost / opened again", fmt.Sprintf("%d / %d", st.cuts, st.reopened)},
		{"Location pings stored", fmt.Sprint(st.pings)},
		{"API error rate", ratio(st.failedCalls, st.calls)},
		{"Connections lost, request retried", fmt.Sprint(st.lost)},
		{"Worker unavailable, health samples", fmt.Sprintf("%d of %d", st.workerDown, st.healthChecks)},
		{"Dispatch errors in the worker", fmt.Sprint(st.dispatchErrors)},
		{"Queue backlog, most overdue jobs / unacked messages", fmt.Sprintf("%d / %d", st.maxLate, st.maxUnacked)},
		{"Dead letters", fmt.Sprint(st.dead)},
	}
	md := "| Metric | Value |\n|---|---|\n"
	fmt.Println()
	for _, r := range rows {
		fmt.Printf("%-55s %s\n", r[0], r[1])
		md += "| " + r[0] + " | " + r[1] + " |\n"
	}
	if *report != "" {
		if err := os.WriteFile(*report, []byte(md), 0o644); err != nil {
			return err
		}
	}
	if *seenLog != "" {
		var b strings.Builder
		for id, at := range st.seen {
			fmt.Fprintf(&b, "%s %d\n", id, at.UnixMicro())
		}
		if err := os.WriteFile(*seenLog, []byte(b.String()), 0o644); err != nil {
			return err
		}
	}
	for e, n := range st.errors {
		fmt.Printf("error x%d: %s\n", n, e)
	}
	if duplicates+st.overload+mismatched+st.lateAccepted+st.replaysApplied+st.snoopsAllowed > 0 {
		return fmt.Errorf("invariant violated")
	}
	if len(st.created) < *nOrders {
		return fmt.Errorf("only %d of %d orders were created", len(st.created), *nOrders)
	}
	fmt.Println("PASS: every correctness check held")
	return nil
}
