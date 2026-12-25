// Command simulator drives a running Tomato Live deployment end to end through
// its public API only, then audits the result from the outside.
//
//	go run ./scripts/simulator.go -url http://localhost:8080 -riders 100 -orders 300 -duration 2m
package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
)

var (
	base     = flag.String("url", "http://localhost:8080", "API base URL")
	secret   = flag.String("secret", "whsec_aiopen_r2_test", "payment webhook secret")
	nRiders  = flag.Int("riders", 100, "riders")
	nRests   = flag.Int("restaurants", 10, "restaurants")
	nCust    = flag.Int("customers", 100, "customers")
	nOrders  = flag.Int("orders", 300, "orders")
	capacity = flag.Int("capacity", 2, "orders a rider can carry")
	duration = flag.Duration("duration", 2*time.Minute, "period over which orders are created")
	settle   = flag.Duration("settle", 45*time.Second, "how long to wait for stragglers afterwards")
	ping     = flag.Duration("ping", 5*time.Second, "location ping interval")
	poll     = flag.Duration("poll", 500*time.Millisecond, "offer poll interval")
	carry    = flag.Duration("carry", 8*time.Second, "simulated time from pickup to delivery")
	ignore   = flag.Float64("ignore", 0.05, "probability that a rider lets an offer expire")
	lat      = flag.Float64("lat", 12.9716, "centre latitude")
	lng      = flag.Float64("lng", 77.5946, "centre longitude")
)

var client = &http.Client{Timeout: 20 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 200, MaxConnsPerHost: 200}}

type actor struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

type orderView struct {
	ID          string          `json:"id"`
	Status      string          `json:"status"`
	Total       json.RawMessage `json:"total"`
	RiderID     *string         `json:"rider_id"`
	ReadyAt     *time.Time      `json:"ready_at"`
	AssignedAt  *time.Time      `json:"assigned_at"`
	DeliveredAt *time.Time      `json:"delivered_at"`
}

// stats is what the simulator observed as a client.
type stats struct {
	sync.Mutex
	created   map[string]actor           // order -> customer
	accepts   map[string]map[string]bool // order -> riders told "you got it"
	load      map[string]int             // rider -> orders carried right now
	overload  int
	seen      map[string]bool // offers noticed
	ignored   map[string]bool
	errors    map[string]int
	pings     int
	latencies []time.Duration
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
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var actors struct{ Riders, Restaurants, Customers []actor }
	if err := call(ctx, "POST", "/api/eval/actors", "", map[string]any{"riders": *nRiders, "restaurants": *nRests, "customers": *nCust,
		"near": map[string]float64{"lat": *lat, "lng": *lng}, "rider_capacity": *capacity}, &actors); err != nil {
		return fmt.Errorf("create actors: %w", err)
	}
	fmt.Printf("%d riders, %d restaurants, %d customers; %d orders over %s\n", *nRiders, *nRests, *nCust, *nOrders, *duration)
	st := &stats{created: map[string]actor{}, accepts: map[string]map[string]bool{}, load: map[string]int{},
		seen: map[string]bool{}, ignored: map[string]bool{}, errors: map[string]int{}}

	var riders, orders sync.WaitGroup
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
		busy := len(st.accepts) < len(st.created)
		for _, n := range st.load {
			busy = busy || n > 0
		}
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
	if err := call(ctx, "POST", "/api/orders", cust.Token, body, &o, "Idempotency-Key", key); err != nil {
		st.fail("create order", err)
		return
	}
	st.Lock()
	st.created[o.ID] = cust
	st.Unlock()
	hook := fmt.Appendf(nil, `{"id":"evt-%s","type":"payment.succeeded","data":{"order_id":"%s","amount":%s}}`, key, o.ID, o.Total)
	if err := call(ctx, "POST", "/api/payments/webhook", "", hook, nil, "X-Signature", sign(hook)); err != nil {
		st.fail("webhook", err)
		return
	}
	for _, s := range []string{"ACCEPTED", "READY"} {
		if err := call(ctx, "POST", "/api/orders/"+o.ID+"/status", rest.Token, map[string]string{"status": s}, nil); err != nil {
			st.fail(s, err)
			return
		}
	}
}

// ride moves one rider around, pings, and accepts and delivers offers.
func ride(ctx context.Context, st *stats, r actor) {
	path := "/api/riders/" + r.ID
	a := rand.Float64() * 2 * math.Pi
	d := 0.02 * math.Sqrt(rand.Float64())
	pLat, pLng := *lat+d*math.Sin(a), *lng+d*math.Cos(a)
	// Random phase, so 100 riders do not ping in lockstep.
	select {
	case <-ctx.Done():
		return
	case <-time.After(rand.N(*poll)):
	}
	pings, polls := time.NewTicker(*ping), time.NewTicker(*poll)
	defer pings.Stop()
	defer polls.Stop()
	var trips sync.WaitGroup
	defer trips.Wait()
	sendPing := func() {
		pLat += (rand.Float64() - 0.5) * 0.0006 // about 30 m, a few seconds of riding
		pLng += (rand.Float64() - 0.5) * 0.0006
		if err := call(ctx, "POST", path+"/location", r.Token, map[string]any{"lat": pLat, "lng": pLng, "timestamp": time.Now().UnixMilli()}, nil); err != nil {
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
	for {
		select {
		case <-ctx.Done():
			return
		case <-pings.C:
			sendPing()
		case <-polls.C:
			var in struct {
				Offers []struct {
					OfferID string `json:"offer_id"`
					OrderID string `json:"order_id"`
				}
			}
			if err := call(ctx, "GET", path+"/offers", r.Token, nil, &in); err != nil {
				if ctx.Err() == nil {
					st.fail("offers", err)
				}
				continue
			}
			for _, o := range in.Offers {
				st.Lock()
				if !st.seen[o.OfferID] {
					st.seen[o.OfferID] = true
					st.ignored[o.OfferID] = rand.Float64() < *ignore
				}
				skip := st.ignored[o.OfferID]
				st.Unlock()
				if skip {
					continue
				}
				if err := call(ctx, "POST", path+"/offers/"+o.OfferID+"/accept", r.Token, nil, nil); err != nil {
					if ctx.Err() == nil {
						st.fail("accept", err)
					}
					continue
				}
				st.Lock()
				if st.accepts[o.OrderID] == nil {
					st.accepts[o.OrderID] = map[string]bool{}
				}
				st.accepts[o.OrderID][r.ID] = true
				if st.load[r.ID]++; st.load[r.ID] > *capacity {
					st.overload++
				}
				st.Unlock()
				trips.Go(func() { deliver(ctx, st, r, o.OrderID) })
			}
		}
	}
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
		if err := call(ctx, "POST", "/api/orders/"+order+"/status", r.Token, map[string]string{"status": s}, nil); err != nil {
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
			if err := call(ctx, "GET", "/api/orders/"+id, cust.Token, nil, &o); err != nil {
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
			if !st.accepts[id][*o.RiderID] {
				mismatched++
			}
		})
	}
	wg.Wait()
	duplicates, ignored := 0, 0
	for _, rs := range st.accepts {
		if len(rs) > 1 {
			duplicates++
		}
	}
	for _, v := range st.ignored {
		if v {
			ignored++
		}
	}
	slices.Sort(st.latencies)
	var sum time.Duration
	for _, l := range st.latencies {
		sum += l
	}
	pct := func(p float64) time.Duration {
		if len(st.latencies) == 0 {
			return 0
		}
		return st.latencies[int(math.Ceil(p*float64(len(st.latencies))))-1].Round(time.Millisecond)
	}
	avg := time.Duration(0)
	if len(st.latencies) > 0 {
		avg = (sum / time.Duration(len(st.latencies))).Round(time.Millisecond)
	}
	fmt.Printf(`
---------------- summary ----------------
Orders created              %d
Orders assigned             %d
Orders unassigned           %d
Successful deliveries       %d
Location pings accepted     %d
Dispatch latency (READY to accepted, including the rider's reaction time)
  average                   %s
  P50                       %s
  P95                       %s
  max                       %s
Offers left to expire       %d
Duplicate assignments       %d
Rider capacity violations   %d
Server/client disagreement  %d
`, len(st.created), assigned, len(st.created)-assigned, delivered, st.pings, avg, pct(.5), pct(.95), pct(1), ignored, duplicates, st.overload, mismatched)
	for e, n := range st.errors {
		fmt.Printf("error x%d: %s\n", n, e)
	}
	if duplicates+st.overload+mismatched > 0 {
		return fmt.Errorf("invariant violated")
	}
	if len(st.created) < *nOrders {
		return fmt.Errorf("only %d of %d orders were created", len(st.created), *nOrders)
	}
	fmt.Println("PASS: no duplicate assignment, no capacity violation")
	return nil
}
