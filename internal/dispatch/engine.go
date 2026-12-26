// Package dispatch finds a rider for every READY order.
//
// Redis proposes, PostgreSQL disposes: Redis GEO yields candidates and Redis
// Streams delivers wake-ups, but every decision is a PostgreSQL transaction
// that starts by locking the order row.
//
// Every transaction locks the order row first (serialising all work on that order)
// and then touches at most one rider row.
// Nobody ever holds two rider locks, so rider locks cannot form a deadlock cycle.
package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tomatolive/internal/config"
	"tomatolive/internal/domain"
	"tomatolive/internal/events"
	"tomatolive/internal/platform"
	"tomatolive/internal/riders"
)

type Engine struct {
	db     *pgxpool.Pool
	locs   *riders.LocationStore
	notify events.Notifier
	cfg    config.Config
	log    *slog.Logger
}

func NewEngine(db *pgxpool.Pool, locs *riders.LocationStore, n events.Notifier, cfg config.Config, log *slog.Logger) *Engine {
	return &Engine{db, locs, n, cfg, log}
}

type Outcome string

const (
	Offered     Outcome = "offered"
	Outstanding Outcome = "offer_outstanding" // a live offer already exists
	NoRider     Outcome = "no_rider"
	NotNeeded   Outcome = "not_needed" // assigned, cancelled or not READY
	GaveUp      Outcome = "failed"
)

// Process advances one order by at most one offer. It is safe to call any
// number of times, from any number of workers, for the same order.
func (e *Engine) Process(ctx context.Context, orderID uuid.UUID) (Outcome, error) {
	var pickup domain.Point
	var attempts int
	var hadOffer, due bool
	err := e.db.QueryRow(ctx, `SELECT r.lat, r.lng, j.attempts, j.first_offer_at IS NOT NULL,
		EXISTS (SELECT 1 FROM rider_offers f WHERE f.order_id = o.id AND f.status = 'PENDING' AND f.expires_at <= clock_timestamp())
		FROM orders o
		JOIN restaurants r ON r.id = o.restaurant_id JOIN dispatch_jobs j ON j.order_id = o.id
		WHERE o.id = $1`, orderID).Scan(&pickup.Lat, &pickup.Lng, &attempts, &hadOffer, &due)
	if errors.Is(err, pgx.ErrNoRows) {
		return NotNeeded, nil
	}
	if err != nil {
		return "", err
	}
	if due {
		// Expiry commits on its own so that releasing rider A and reserving rider B
		// never happen in one transaction (that could deadlock with the reverse).
		if err := e.expireIfDue(ctx, orderID); err != nil {
			return "", fmt.Errorf("expire: %w", err)
		}
	}

	// Redis is queried before the transaction so no row lock waits on it. The
	// search widens with every fruitless attempt.
	radius := math.Min(e.cfg.RadiusKM*float64(attempts+1), e.cfg.MaxRadiusKM)
	limit := min(200*(attempts+1), 1000)
	cands, err := e.locs.Nearby(ctx, pickup, radius, limit)
	if err != nil {
		return "", err
	}

	at := Attempt{Retry: attempts, RadiusKM: radius}
	err = pgx.BeginFunc(ctx, e.db, func(tx pgx.Tx) (err error) {
		// Writes that need no answer are collected and sent in one round trip.
		writes := &pgx.Batch{}
		if at.Outcome, err = e.offerNext(ctx, tx, writes, orderID, pickup, cands, &at); err != nil {
			return err
		}
		if err = record(writes, orderID, &at); err != nil || writes.Len() == 0 {
			return err
		}
		return tx.SendBatch(ctx, writes).Close()
	})
	if err != nil {
		return "", err
	}
	if at.Outcome == Offered {
		if !hadOffer {
			platform.FirstOfferLatency.Observe(float64(at.SinceReadyMS) / 1000)
		}
		e.notify.Send(ctx, events.OffersTopic, at.RiderID.String())
	}
	if at.decided() {
		e.log.Info("dispatch decision", "order_id", orderID, "outcome", at.Outcome, "retry", at.Retry, "radius_km", radius,
			"candidates", at.Total, "results", at.tally, "rider_id", at.RiderID, "offer_id", at.OfferID,
			"offer_expires_at", at.OfferExpiresAt, "since_ready_ms", at.SinceReadyMS)
	}
	return at.Outcome, nil
}

func (e *Engine) expireIfDue(ctx context.Context, orderID uuid.UUID) error {
	expired := false
	err := pgx.BeginFunc(ctx, e.db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT 1 FROM orders WHERE id = $1 FOR UPDATE`, orderID); err != nil {
			return err
		}
		var due bool
		err := tx.QueryRow(ctx, `SELECT expires_at <= clock_timestamp() FROM rider_offers
			WHERE order_id = $1 AND status = 'PENDING'`, orderID).Scan(&due)
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && !due) {
			return nil
		}
		if err != nil {
			return err
		}
		rider, ok, err := riders.ResolvePendingOffer(ctx, tx, orderID, "EXPIRED")
		if err != nil || !ok {
			return err
		}
		expired = true
		return events.Append(ctx, tx, orderID, events.OfferExpired, map[string]any{"rider_id": rider})
	})
	if err == nil && expired {
		platform.OffersExpired.Inc()
	}
	return err
}

// offerNext runs with the order row locked, so of any number of concurrent
// workers one creates the offer and the rest see it and stop.
func (e *Engine) offerNext(ctx context.Context, tx pgx.Tx, writes *pgx.Batch, orderID uuid.UUID, pickup domain.Point,
	cands []riders.Candidate, at *Attempt) (Outcome, error) {
	var status domain.Status
	var drop domain.Point
	var assigned bool
	var liveUntil *time.Time
	var known map[uuid.UUID]facts
	// One round trip, but three statements: each takes its own snapshot, so the
	// second and third see everything committed before the lock was granted.
	reads := &pgx.Batch{}
	reads.Queue(`SELECT status, drop_lat, drop_lng FROM orders WHERE id = $1 FOR UPDATE`, orderID).
		QueryRow(func(row pgx.Row) error { return row.Scan(&status, &drop.Lat, &drop.Lng) })
	reads.Queue(`SELECT
		EXISTS (SELECT 1 FROM rider_assignments WHERE order_id = $1 AND status <> 'CANCELLED'),
		(SELECT expires_at FROM rider_offers WHERE order_id = $1 AND status = 'PENDING')`,
		orderID).QueryRow(func(row pgx.Row) error { return row.Scan(&assigned, &liveUntil) })
	e.eligible(reads, orderID, cands, &known)
	if err := tx.SendBatch(ctx, reads).Close(); err != nil {
		return "", err
	}
	if status != domain.Ready || assigned {
		return NotNeeded, setJob(ctx, tx, orderID, `status = 'DONE'`)
	}
	if liveUntil != nil {
		return Outstanding, setJob(ctx, tx, orderID, `status = 'OFFERED', next_attempt_at = $2`, *liveUntil)
	}

	ranked := rank(cands, known, pickup, drop, e.cfg.Weights, e.cfg.AvgSpeedKMH, e.cfg.HeartbeatTTL,
		e.cfg.SilentAfter, e.cfg.Strategy != "scored", e.cfg.BatchingEnabled, time.Now())
	at.observe(cands, known, ranked)
	for i, s := range ranked {
		// eligible() read without locks; the reservation is the real decision.
		ok, now, err := riders.TryReserve(ctx, tx, s.RiderID)
		if err != nil {
			return "", err
		}
		if !ok {
			at.result[s.RiderID] = "slot_just_taken" // by another order, a moment ago
			continue
		}
		at.result[s.RiderID] = "selected"
		return Offered, e.createOffer(writes, orderID, at, now, ranked[i:])
	}
	return e.backOff(ctx, tx, orderID)
}

func (e *Engine) createOffer(b *pgx.Batch, orderID uuid.UUID, at *Attempt, now time.Time, ranked []Scored) error {
	win := ranked[0]
	decision, err := json.Marshal(map[string]any{
		"strategy": e.cfg.Strategy, "radius_km": at.RadiusKM, "online_riders_considered": at.online, "eligible_riders": len(ranked),
		"weights": e.cfg.Weights, "chosen": win, "runners_up": ranked[1:min(len(ranked), 4)],
	})
	if err != nil {
		return err
	}
	offerID := uuid.New()
	expires := now.Add(e.cfg.OfferTTL) // now is the database's clock
	b.Queue(`INSERT INTO rider_offers (id, order_id, rider_id, created_at, expires_at, decision)
		VALUES ($1, $2, $3, $4, $5, $6)`, offerID, orderID, win.RiderID, now, expires, decision)
	at.RiderID, at.OfferID, at.OfferExpiresAt = &win.RiderID, &offerID, &expires
	// next_attempt_at doubles as the expiry timer: no goroutine sleeps for 30s,
	// so a crashed worker loses no timers.
	b.Queue(`UPDATE dispatch_jobs SET updated_at = now(), status = 'OFFERED', attempts = 0, next_attempt_at = $2,
		first_offer_at = COALESCE(first_offer_at, clock_timestamp()) WHERE order_id = $1`, orderID, expires)
	return events.Queue(b, orderID, events.OfferCreated, map[string]any{
		"offer_id": offerID, "rider_id": win.RiderID, "expires_at": expires, "score": round(win.Score)})
}

// backOff schedules a retry (1s, 2s, 4s, then every 5s) or gives up.
func (e *Engine) backOff(ctx context.Context, tx pgx.Tx, orderID uuid.UUID) (Outcome, error) {
	var attempts int
	if err := tx.QueryRow(ctx, `UPDATE dispatch_jobs SET status = 'WAITING', attempts = attempts + 1, updated_at = now(),
		next_attempt_at = clock_timestamp() + make_interval(secs => LEAST(power(2, LEAST(attempts, 10)), 5))
		WHERE order_id = $1 RETURNING attempts`, orderID).Scan(&attempts); err != nil {
		return "", err
	}
	if attempts < e.cfg.MaxAttempts {
		return NoRider, nil
	}
	if err := setJob(ctx, tx, orderID, `status = 'FAILED', last_error = 'no eligible rider'`); err != nil {
		return "", err
	}
	return GaveUp, events.Append(ctx, tx, orderID, events.DispatchFailed, map[string]any{"attempts": attempts})
}

func setJob(ctx context.Context, tx pgx.Tx, orderID uuid.UUID, set string, args ...any) error {
	_, err := tx.Exec(ctx, `UPDATE dispatch_jobs SET updated_at = now(), `+set+` WHERE order_id = $1`,
		append([]any{orderID}, args...)...)
	return err
}

// eligible queues one query for what PostgreSQL knows about the candidates and
// why some of them may not be offered this order.
func (e *Engine) eligible(b *pgx.Batch, orderID uuid.UUID, cands []riders.Candidate, out *map[uuid.UUID]facts) {
	ids := make([]uuid.UUID, len(cands))
	for i, c := range cands {
		ids[i] = c.RiderID
	}
	b.Queue(`
		SELECT r.id, r.capacity, r.reserved_slots, r.offers_total, r.offers_accepted, act.n,
		       CASE WHEN act.n = 1 THEN act.status END, COALESCE(act.plat,0), COALESCE(act.plng,0),
		       COALESCE(act.dlat,0), COALESCE(act.dlng,0),
		       CASE WHEN NOT r.is_active THEN 'inactive' WHEN tried.declined THEN 'declined_this_order'
		            WHEN tried.missed THEN 'missed_this_order' WHEN r.reserved_slots >= r.capacity THEN 'at_capacity' ELSE '' END
		FROM riders r
		LEFT JOIN (
			SELECT f.rider_id, bool_or(f.status = 'REJECTED') AS declined,
			       bool_or(f.status = 'EXPIRED' AND f.resolved_at > now() - $3::interval) AS missed
			FROM rider_offers f WHERE f.order_id = $2 GROUP BY 1) tried ON tried.rider_id = r.id
		CROSS JOIN LATERAL (
			SELECT count(*)::int AS n, min(o.status) AS status, min(rs.lat) AS plat, min(rs.lng) AS plng,
			       min(o.drop_lat) AS dlat, min(o.drop_lng) AS dlng
			FROM rider_assignments a JOIN orders o ON o.id = a.order_id JOIN restaurants rs ON rs.id = o.restaurant_id
			WHERE a.rider_id = r.id AND a.status = 'ACTIVE'
			  AND r.is_active AND r.reserved_slots < r.capacity) act -- not looked up for riders who are out anyway
		WHERE r.id = ANY($1)`,
		ids, orderID, e.cfg.RiderCooldown).Query(func(rows pgx.Rows) error {
		*out = make(map[uuid.UUID]facts, len(cands))
		for rows.Next() {
			var id uuid.UUID
			var f facts
			if err := rows.Scan(&id, &f.Capacity, &f.Reserved, &f.OffersTotal, &f.OffersDone, &f.ActiveOrders,
				&f.OtherStatus, &f.OtherPickup.Lat, &f.OtherPickup.Lng, &f.Drop.Lat, &f.Drop.Lng, &f.Excluded); err != nil {
				return err
			}
			(*out)[id] = f
		}
		return rows.Err()
	})
}

// Redispatch revives a FAILED job (admin action).
func (e *Engine) Redispatch(ctx context.Context, orderID uuid.UUID) error {
	tag, err := e.db.Exec(ctx, `UPDATE dispatch_jobs SET status = 'QUEUED', attempts = 0, last_error = NULL,
		next_attempt_at = now(), updated_at = now() WHERE order_id = $1 AND status = 'FAILED'`, orderID)
	if err == nil && tag.RowsAffected() == 0 {
		return domain.E(409, "NOT_FAILED", "Only a failed dispatch can be retried.")
	}
	return err
}

// Decision is the stored explanation of one offer.
type Decision struct {
	OfferID   uuid.UUID       `json:"offer_id"`
	RiderID   uuid.UUID       `json:"rider_id"`
	Status    string          `json:"status"`
	CreatedAt time.Time       `json:"created_at"`
	ExpiresAt time.Time       `json:"expires_at"`
	Resolved  *time.Time      `json:"resolved_at"` // when it was accepted, rejected, expired or cancelled
	Decision  json.RawMessage `json:"decision"`
}

// Explain lists every dispatch decision taken for an order.
func (e *Engine) Explain(ctx context.Context, orderID uuid.UUID) ([]Decision, error) {
	rows, err := e.db.Query(ctx, `SELECT id, rider_id, status, created_at, expires_at, resolved_at, decision
		FROM rider_offers WHERE order_id = $1 ORDER BY created_at`, orderID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Decision])
}
