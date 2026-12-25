package analytics

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tomatolive/internal/dispatch"
	"tomatolive/internal/domain"
	"tomatolive/internal/riders"
	"tomatolive/internal/tracking"
)

// Service answers operational questions with live SQL; nothing is precomputed
// or estimated beyond what is stored.
type Service struct {
	db    *pgxpool.Pool
	locs  *riders.LocationStore
	queue *dispatch.Queue
	speed float64
}

func NewService(db *pgxpool.Pool, l *riders.LocationStore, q *dispatch.Queue, speedKMH float64) *Service {
	return &Service{db, l, q, speedKMH}
}

type Overview struct {
	WindowMinutes       float64        `json:"window_minutes"`
	Orders              int            `json:"orders"`
	OrdersPerMinute     float64        `json:"orders_per_minute"`
	ByStatus            map[string]int `json:"orders_by_status"`
	AvgDeliveryMinutes  *float64       `json:"avg_delivery_minutes"`
	RidersOnline        int64          `json:"riders_online"`
	RiderUtilizationPct *float64       `json:"rider_utilization_pct"`
	DelayedOrders       int            `json:"delayed_orders"`
}

func (s *Service) Overview(ctx context.Context, window time.Duration) (*Overview, error) {
	o := &Overview{WindowMinutes: window.Minutes(), ByStatus: map[string]int{}}
	rows, err := s.db.Query(ctx, `SELECT status, count(*)::int FROM orders WHERE created_at > now() - $1::interval GROUP BY status`, window)
	if err != nil {
		return nil, err
	}
	var st string
	var n int
	if _, err = pgx.ForEachRow(rows, []any{&st, &n}, func() error { o.ByStatus[st] = n; o.Orders += n; return nil }); err != nil {
		return nil, err
	}
	o.OrdersPerMinute = float64(o.Orders) / window.Minutes()
	// Utilisation = share of slots in use, over riders seen working in the window.
	if err = s.db.QueryRow(ctx, `SELECT
		(SELECT avg(extract(epoch FROM delivered_at - created_at) / 60)::float8 FROM orders WHERE delivered_at > now() - $1::interval),
		(SELECT 100.0 * sum(reserved_slots) / NULLIF(sum(capacity), 0) FROM riders r WHERE EXISTS
			(SELECT 1 FROM rider_offers f WHERE f.rider_id = r.id AND f.created_at > now() - $1::interval))::float8`,
		window).Scan(&o.AvgDeliveryMinutes, &o.RiderUtilizationPct); err != nil {
		return nil, err
	}
	if o.RidersOnline, err = s.locs.OnlineCount(ctx); err != nil {
		return nil, err
	}
	d, err := s.Delays(ctx, window)
	if err != nil {
		return nil, err
	}
	o.DelayedOrders = d.Delayed
	return o, nil
}

type DispatchReport struct {
	WindowMinutes        float64        `json:"window_minutes"`
	ReadyOrders          int            `json:"ready_orders"`
	Assigned             int            `json:"assigned_orders"`
	AssignmentSuccessPct *float64       `json:"assignment_success_rate_pct"`
	AvgFirstOfferSeconds *float64       `json:"avg_ready_to_first_offer_seconds"`
	P50AssignSeconds     *float64       `json:"p50_ready_to_assigned_seconds"`
	P95AssignSeconds     *float64       `json:"p95_ready_to_assigned_seconds"`
	AvgAssignSeconds     *float64       `json:"avg_dispatch_seconds"`
	Offers               map[string]int `json:"offers_by_status"`
	OfferAcceptancePct   *float64       `json:"offer_acceptance_rate_pct"`
	Jobs                 map[string]int `json:"jobs_by_status"`
	QueuePending         int64          `json:"queue_unacked"`
	DeadLetters          int64          `json:"dead_letters"`
}

func (s *Service) Dispatch(ctx context.Context, window time.Duration) (*DispatchReport, error) {
	r := &DispatchReport{WindowMinutes: window.Minutes(), Offers: map[string]int{}, Jobs: map[string]int{}}
	err := s.db.QueryRow(ctx, `
		SELECT count(*)::int, count(a.id)::int, (100.0 * count(a.id) / NULLIF(count(*), 0))::float8,
		       avg(extract(epoch FROM j.first_offer_at - o.ready_at))::float8,
		       (percentile_cont(0.5)  WITHIN GROUP (ORDER BY extract(epoch FROM a.assigned_at - o.ready_at)))::float8,
		       (percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM a.assigned_at - o.ready_at)))::float8,
		       avg(extract(epoch FROM a.assigned_at - o.ready_at))::float8
		FROM orders o JOIN dispatch_jobs j ON j.order_id = o.id
		LEFT JOIN rider_assignments a ON a.order_id = o.id AND a.status <> 'CANCELLED'
		WHERE o.created_at > now() - $1::interval`, window).Scan(&r.ReadyOrders, &r.Assigned, &r.AssignmentSuccessPct,
		&r.AvgFirstOfferSeconds, &r.P50AssignSeconds, &r.P95AssignSeconds, &r.AvgAssignSeconds)
	if err != nil {
		return nil, err
	}
	for sql, dst := range map[string]map[string]int{
		`SELECT status, count(*)::int FROM rider_offers WHERE created_at > now() - $1::interval GROUP BY 1`:  r.Offers,
		`SELECT status, count(*)::int FROM dispatch_jobs WHERE created_at > now() - $1::interval GROUP BY 1`: r.Jobs,
	} {
		rows, err := s.db.Query(ctx, sql, window)
		if err != nil {
			return nil, err
		}
		var st string
		var n int
		if _, err = pgx.ForEachRow(rows, []any{&st, &n}, func() error { dst[st] = n; return nil }); err != nil {
			return nil, err
		}
	}
	if done := r.Offers["ACCEPTED"] + r.Offers["REJECTED"] + r.Offers["EXPIRED"]; done > 0 {
		p := 100 * float64(r.Offers["ACCEPTED"]) / float64(done)
		r.OfferAcceptancePct = &p
	}
	r.QueuePending, r.DeadLetters, err = s.queue.Stats(ctx)
	return r, err
}

type DelayReport struct {
	WindowMinutes float64            `json:"window_minutes"`
	Examined      int                `json:"orders_examined"`
	Delayed       int                `json:"delayed_orders"`
	ByCategory    map[Category]int   `json:"by_category"`
	Examples      map[string][]Delay `json:"examples"`
}

// Delays runs the same classifier the support assistant uses over recent orders.
func (s *Service) Delays(ctx context.Context, window time.Duration) (*DelayReport, error) {
	fs, err := s.facts(ctx, `o.created_at > now() - $1::interval AND o.status <> 'CANCELLED' ORDER BY o.created_at DESC LIMIT 5000`, window)
	if err != nil {
		return nil, err
	}
	r := &DelayReport{WindowMinutes: window.Minutes(), Examined: len(fs), ByCategory: map[Category]int{}, Examples: map[string][]Delay{}}
	for _, f := range fs {
		if d := Classify(f); d.IsDelayed {
			r.Delayed++
			r.ByCategory[d.Category]++
			if len(r.Examples) < 10 {
				r.Examples[f.Order.ID.String()] = []Delay{d}
			}
		}
	}
	return r, nil
}

// DelayFor classifies one order, including the rider's live heartbeat.
func (s *Service) DelayFor(ctx context.Context, o domain.Order) (Delay, error) {
	f := DelayFacts{Order: o, Now: time.Now(), ExpectedRideMn: s.rideMinutes(o)}
	if err := s.db.QueryRow(ctx, `SELECT count(*)::int, (count(*) FILTER (WHERE status IN ('EXPIRED','REJECTED')))::int
		FROM rider_offers WHERE order_id = $1`, o.ID).Scan(&f.OffersTotal, &f.OffersMissed); err != nil {
		return Delay{}, err
	}
	if o.RiderID != nil {
		// If Redis is down the position is simply unknown; the recorded
		// timestamps still explain most delays.
		loc, err := s.locs.Get(ctx, *o.RiderID)
		f.LocationKnown, f.RiderOnline = err == nil, loc != nil
	}
	return Classify(f), nil
}

func (s *Service) rideMinutes(o domain.Order) float64 {
	return tracking.RideMinutes(o.Pickup, o.Dropoff, s.speed)
}

func (s *Service) facts(ctx context.Context, where string, args ...any) ([]DelayFacts, error) {
	rows, err := s.db.Query(ctx, `SELECT o.id, o.status, o.created_at, o.paid_at, o.accepted_at, o.ready_at, o.picked_up_at,
		o.delivered_at, r.lat, r.lng, o.drop_lat, o.drop_lng, r.prep_minutes, a.rider_id, a.assigned_at, f.total, f.missed
		FROM orders o JOIN restaurants r ON r.id = o.restaurant_id
		LEFT JOIN rider_assignments a ON a.order_id = o.id AND a.status <> 'CANCELLED'
		CROSS JOIN LATERAL (SELECT count(*)::int AS total, (count(*) FILTER (WHERE status IN ('EXPIRED','REJECTED')))::int AS missed
			FROM rider_offers WHERE order_id = o.id) f
		WHERE `+where, args...)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (DelayFacts, error) {
		f := DelayFacts{Now: now}
		o := &f.Order
		err := row.Scan(&o.ID, &o.Status, &o.CreatedAt, &o.PaidAt, &o.AcceptedAt, &o.ReadyAt, &o.PickedUpAt, &o.DeliveredAt,
			&o.Pickup.Lat, &o.Pickup.Lng, &o.Dropoff.Lat, &o.Dropoff.Lng, &o.PrepMinutes, &o.RiderID, &o.AssignedAt,
			&f.OffersTotal, &f.OffersMissed)
		f.ExpectedRideMn = s.rideMinutes(*o)
		return f, err
	})
}

// Integrity re-derives the invariants from source rows. All counts must be 0.
type Integrity struct {
	DuplicateAssignments int  `json:"orders_with_multiple_riders"`
	OverCapacity         int  `json:"riders_over_capacity"`
	CounterDrift         int  `json:"riders_with_counter_drift"`
	LateAcceptances      int  `json:"offers_accepted_after_expiry"`
	DuplicatePayments    int  `json:"orders_paid_twice"`
	UnpaidInKitchen      int  `json:"unpaid_orders_accepted"`
	Healthy              bool `json:"healthy"`
}

func (s *Service) Integrity(ctx context.Context) (*Integrity, error) {
	var i Integrity
	err := s.db.QueryRow(ctx, `
		WITH used AS (
			SELECT r.id, r.capacity, r.reserved_slots,
			       (SELECT count(*) FROM rider_assignments a WHERE a.rider_id = r.id AND a.status = 'ACTIVE') AS active,
			       (SELECT count(*) FROM rider_offers f WHERE f.rider_id = r.id AND f.status = 'PENDING') AS pending
			FROM riders r)
		SELECT (SELECT count(*)::int FROM (SELECT 1 FROM rider_assignments WHERE status <> 'CANCELLED' GROUP BY order_id HAVING count(*) > 1) x),
		       (SELECT count(*)::int FROM used WHERE active + pending > capacity),
		       (SELECT count(*)::int FROM used WHERE active + pending <> reserved_slots),
		       (SELECT count(*)::int FROM rider_offers WHERE status = 'ACCEPTED' AND resolved_at > expires_at),
		       (SELECT count(*)::int FROM (SELECT 1 FROM payments GROUP BY order_id HAVING count(*) > 1) x),
		       (SELECT count(*)::int FROM orders WHERE status IN ('ACCEPTED','READY','PICKED_UP','DELIVERED') AND payment_status <> 'PAID')`).
		Scan(&i.DuplicateAssignments, &i.OverCapacity, &i.CounterDrift, &i.LateAcceptances, &i.DuplicatePayments, &i.UnpaidInKitchen)
	i.Healthy = i.DuplicateAssignments+i.OverCapacity+i.CounterDrift+i.LateAcceptances+i.DuplicatePayments+i.UnpaidInKitchen == 0
	return &i, err
}

type TimelineEvent struct {
	Type string    `json:"type"`
	At   time.Time `json:"at"`
	Data any       `json:"data"`
}

// Timeline returns the order's recorded events.
func (s *Service) Timeline(ctx context.Context, id uuid.UUID, includeInternal bool) ([]TimelineEvent, error) {
	rows, err := s.db.Query(ctx, `SELECT type, created_at, data FROM order_events
		WHERE order_id = $1 AND (public OR $2) ORDER BY id`, id, includeInternal)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[TimelineEvent])
}
