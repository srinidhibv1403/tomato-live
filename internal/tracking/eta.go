// Package tracking computes ETAs and streams live order updates.
package tracking

import (
	"context"
	"math"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"tomatolive/internal/domain"
	"tomatolive/internal/riders"
)

// ETA is always an estimate from distance and averages. No live traffic source
// is integrated, and Method says so.
type ETA struct {
	Minutes       int       `json:"minutes"`
	Seconds       int       `json:"seconds"`
	ArrivalAt     time.Time `json:"arrival_at"`
	Estimated     bool      `json:"estimated"`
	Method        string    `json:"method"`
	PrepMinutes   float64   `json:"prep_minutes_remaining"`
	PickupMinutes float64   `json:"rider_to_restaurant_minutes"`
	DropMinutes   float64   `json:"to_customer_minutes"`
	// How good the rider's position behind this estimate is: live, last_known
	// (no ping for 15 s), unavailable (offline: a typical distance is assumed
	// instead) or no_rider.
	RiderPosition string `json:"rider_position"`
}

const (
	roadFactor      = 1.3 // roads are longer than the straight line
	handoverMinutes = 2.0
	assumedPickupKM = 2.0 // used until a rider is assigned
	acceptMinutes   = 2.0 // typical wait for the restaurant to accept
	method          = "distance_and_average_speed_no_live_traffic"
	minHistory      = 5
)

// RideMinutes is the modelled riding time between two points, without handover.
func RideMinutes(a, b domain.Point, speedKMH float64) float64 {
	return domain.DistanceKM(a, b) * roadFactor / speedKMH * 60
}

// Estimate is pure: the same inputs always give the same ETA.
// factor scales riding time by the restaurant's delivery history (1 = no data).
func Estimate(o domain.Order, loc *riders.Location, speedKMH, factor float64, staleAfter time.Duration, now time.Time) *ETA {
	if o.Status.Terminal() {
		return nil
	}
	ride := func(km float64) float64 { return km * roadFactor / speedKMH * 60 * factor }
	e := &ETA{Estimated: true, Method: method, RiderPosition: "live"}
	switch {
	case o.RiderID == nil:
		e.RiderPosition = "no_rider"
	case loc == nil:
		e.RiderPosition = "unavailable"
	case now.Sub(loc.ReceivedAt) > staleAfter:
		e.RiderPosition = "last_known"
	}
	if o.Status == domain.PickedUp {
		km := domain.DistanceKM(o.Pickup, o.Dropoff)
		if loc != nil {
			km = domain.DistanceKM(loc.Point, o.Dropoff)
		}
		e.DropMinutes = ride(km) + handoverMinutes
	} else {
		switch o.Status {
		case domain.Placed:
			e.PrepMinutes = float64(o.PrepMinutes) + acceptMinutes
		case domain.Accepted:
			e.PrepMinutes = math.Max(1, float64(o.PrepMinutes)-now.Sub(*o.AcceptedAt).Minutes())
		}
		km := assumedPickupKM
		if o.RiderID != nil && loc != nil {
			km = domain.DistanceKM(loc.Point, o.Pickup)
		}
		e.PickupMinutes = ride(km)
		e.DropMinutes = ride(domain.DistanceKM(o.Pickup, o.Dropoff)) + 2*handoverMinutes
	}
	// The rider is dispatched only once food is ready, so the legs add up.
	total := e.PrepMinutes + e.PickupMinutes + e.DropMinutes
	e.Seconds = int(math.Round(total * 60))
	e.Minutes = int(math.Ceil(total))
	e.ArrivalAt = now.Add(time.Duration(e.Seconds) * time.Second).UTC().Truncate(time.Second)
	e.PrepMinutes, e.PickupMinutes, e.DropMinutes = r1(e.PrepMinutes), r1(e.PickupMinutes), r1(e.DropMinutes)
	return e
}

func r1(f float64) float64 { return math.Round(f*10) / 10 }

// Estimator adds live location and delivery history to Estimate.
type Estimator struct {
	db    *pgxpool.Pool
	locs  *riders.LocationStore
	speed float64
	stale time.Duration

	mu    sync.Mutex
	cache map[uuid.UUID]cached
}

type cached struct {
	factor float64
	until  time.Time
}

func NewEstimator(db *pgxpool.Pool, l *riders.LocationStore, speedKMH float64, staleAfter time.Duration) *Estimator {
	return &Estimator{db: db, locs: l, speed: speedKMH, stale: staleAfter, cache: map[uuid.UUID]cached{}}
}

// For returns the ETA and the rider's live location (either may be nil). If Redis
// is down the location is reported as unavailable: the order itself is still
// known, and that is worth showing.
func (e *Estimator) For(ctx context.Context, o domain.Order) (*ETA, *riders.Location, error) {
	if o.Status.Terminal() {
		return nil, nil, nil
	}
	var loc *riders.Location
	if o.RiderID != nil {
		var err error
		if loc, err = e.locs.Get(ctx, *o.RiderID); ctx.Err() != nil {
			return nil, nil, ctx.Err()
		} else if err != nil {
			loc = nil
		}
	}
	return Estimate(o, loc, e.speed, e.history(ctx, o.RestaurantID), e.stale, time.Now()), loc, nil
}

// history compares real riding times of the restaurant's last deliveries with
// the model. Cached for five minutes; falls back to 1 without enough data.
func (e *Estimator) history(ctx context.Context, restaurant uuid.UUID) float64 {
	e.mu.Lock()
	c, ok := e.cache[restaurant]
	e.mu.Unlock()
	if ok && time.Now().Before(c.until) {
		return c.factor
	}
	factor := 1.0
	rows, err := e.db.Query(ctx, `SELECT extract(epoch FROM o.delivered_at - o.picked_up_at)::float8 / 60,
		r.lat, r.lng, o.drop_lat, o.drop_lng FROM orders o JOIN restaurants r ON r.id = o.restaurant_id
		WHERE o.restaurant_id = $1 AND o.status = 'DELIVERED' AND o.delivered_at > o.picked_up_at + interval '1 minute'
		ORDER BY o.delivered_at DESC LIMIT 50`, restaurant)
	if err != nil {
		return factor
	}
	defer rows.Close()
	var actual, model float64
	n := 0
	for rows.Next() {
		var min float64
		var a, b domain.Point
		if rows.Scan(&min, &a.Lat, &a.Lng, &b.Lat, &b.Lng) != nil {
			return factor
		}
		actual += min
		model += RideMinutes(a, b, e.speed) + handoverMinutes
		n++
	}
	if rows.Err() == nil && n >= minHistory {
		factor = math.Min(2, math.Max(0.7, actual/model)) // bounded so outliers cannot dominate
	}
	e.mu.Lock()
	if len(e.cache) > 10_000 {
		clear(e.cache)
	}
	e.cache[restaurant] = cached{factor, time.Now().Add(5 * time.Minute)}
	e.mu.Unlock()
	return factor
}
