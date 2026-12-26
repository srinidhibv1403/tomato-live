package riders

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tomatolive/internal/domain"
	"tomatolive/internal/events"
	"tomatolive/internal/platform"
)

type Offer struct {
	OfferID uuid.UUID `json:"offer_id" db:"id"`
	OrderID uuid.UUID `json:"order_id" db:"order_id"`
}

type Offers struct {
	db     *pgxpool.Pool
	notify events.Notifier
	queue  Enqueuer
}

// Enqueuer wakes the dispatch worker for an order.
type Enqueuer interface {
	Enqueue(ctx context.Context, orderID uuid.UUID) error
}

func NewOffers(db *pgxpool.Pool, n events.Notifier, q Enqueuer) *Offers { return &Offers{db, n, q} }

// Pending lists the rider's live offers; expired ones are hidden immediately,
// even before the worker has processed the expiry.
func (s *Offers) Pending(ctx context.Context, riderID uuid.UUID) ([]Offer, error) {
	rows, err := s.db.Query(ctx, `SELECT id, order_id FROM rider_offers
		WHERE rider_id = $1 AND status = 'PENDING' AND expires_at > now() ORDER BY created_at`, [16]byte(riderID)) // plain bytes: cheaper to encode, and riders poll constantly
	if err != nil {
		return nil, err
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByName[Offer])
	if out == nil {
		out = []Offer{}
	}
	return out, err
}

// PendingByRider is Pending for many riders in one query. Riders without a live
// offer are left out.
func PendingByRider(ctx context.Context, db *pgxpool.Pool, ids []uuid.UUID) (map[uuid.UUID][]Offer, error) {
	rows, err := db.Query(ctx, `SELECT rider_id, id, order_id FROM rider_offers
		WHERE rider_id = ANY($1) AND status = 'PENDING' AND expires_at > now() ORDER BY created_at`, ids)
	if err != nil {
		return nil, err
	}
	out := map[uuid.UUID][]Offer{}
	var rider uuid.UUID
	var o Offer
	_, err = pgx.ForEachRow(rows, []any{&rider, &o.OfferID, &o.OrderID}, func() error {
		out[rider] = append(out[rider], o)
		return nil
	})
	return out, err
}

// lockOffer takes the locks every order-changing transaction takes, in the
// same order (order row, then offer row), so these paths cannot deadlock.
// It returns the database time at which the offer was found to be live.
func (s *Offers) lockOffer(ctx context.Context, tx pgx.Tx, riderID, offerID uuid.UUID) (orderID uuid.UUID, at time.Time, assigned bool, err error) {
	var status domain.Status
	var offerStatus string
	var expiresAt time.Time
	// One round trip, but separate statements: the later ones see everything
	// committed before the order lock was granted. An offer never changes its
	// order or rider, so finding the order needs no lock.
	b := &pgx.Batch{}
	b.Queue(`SELECT id, status FROM orders WHERE id = (SELECT order_id FROM rider_offers WHERE id = $1 AND rider_id = $2) FOR UPDATE`,
		offerID, riderID).QueryRow(func(row pgx.Row) error {
		err := row.Scan(&orderID, &status)
		if errors.Is(err, pgx.ErrNoRows) { // unknown, or another rider's
			return domain.ErrOfferNotFound
		}
		return err
	})
	// clock_timestamp(), not now(): now() is frozen at transaction start, so a
	// request that waited for the lock could otherwise accept an expired offer.
	b.Queue(`SELECT status, expires_at, clock_timestamp() FROM rider_offers WHERE id = $1 AND rider_id = $2 FOR UPDATE`,
		offerID, riderID).QueryRow(func(row pgx.Row) error { return row.Scan(&offerStatus, &expiresAt, &at) })
	b.Queue(`SELECT EXISTS (SELECT 1 FROM rider_offers f JOIN rider_assignments a ON a.order_id = f.order_id
		WHERE f.id = $1 AND a.status <> 'CANCELLED')`, offerID).
		QueryRow(func(row pgx.Row) error { return row.Scan(&assigned) })
	if err = tx.SendBatch(ctx, b).Close(); err != nil {
		return uuid.Nil, at, false, err
	}
	switch {
	case offerStatus == "EXPIRED", offerStatus == "PENDING" && !at.Before(expiresAt):
		return uuid.Nil, at, false, domain.ErrOfferExpired
	case offerStatus != "PENDING":
		return uuid.Nil, at, false, domain.ErrOfferResolved
	case status != domain.Ready:
		return uuid.Nil, at, false, domain.ErrNotDispatching
	}
	return orderID, at, assigned, nil
}

// Accept turns a live offer into the order's single assignment. The capacity
// slot was reserved when the offer was made and is carried over, so the
// reserved_slots counter does not change here.
func (s *Offers) Accept(ctx context.Context, riderID, offerID uuid.UUID) (uuid.UUID, error) {
	var orderID uuid.UUID
	var waited float64
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) (err error) {
		var decidedAt time.Time
		var assigned bool
		if orderID, decidedAt, assigned, err = s.lockOffer(ctx, tx, riderID, offerID); err != nil {
			return err
		}
		if assigned {
			return domain.ErrAssigned
		}
		// All in one round trip; any error, including a full rider, rolls back everything.
		b := &pgx.Batch{}
		// Defence in depth: lock the rider and recount from the source rows
		// rather than trusting the reservation counter alone.
		b.Queue(`UPDATE riders r SET offers_accepted = offers_accepted + 1 WHERE id = $1
			RETURNING is_active AND (SELECT count(*) FROM rider_assignments a
				WHERE a.rider_id = r.id AND a.status = 'ACTIVE') < capacity`, riderID).QueryRow(func(row pgx.Row) error {
			var free bool
			if err := row.Scan(&free); err != nil {
				return err
			}
			if !free {
				return domain.ErrCapacity
			}
			return nil
		})
		b.Queue(`UPDATE rider_offers SET status = 'ACCEPTED', resolved_at = $2 WHERE id = $1`, offerID, decidedAt)
		b.Queue(`INSERT INTO rider_assignments (id, order_id, rider_id, offer_id) VALUES ($1,$2,$3,$4)`,
			uuid.New(), orderID, riderID, offerID)
		b.Queue(`UPDATE dispatch_jobs j SET status = 'DONE', updated_at = now() FROM orders o
			WHERE j.order_id = $1 AND o.id = j.order_id RETURNING extract(epoch FROM $2::timestamptz - o.ready_at)::float8`,
			orderID, decidedAt).QueryRow(func(row pgx.Row) error { return row.Scan(&waited) })
		if err = events.Queue(b, orderID, events.RiderAssigned, map[string]any{"rider_id": riderID}); err != nil {
			return err
		}
		return tx.SendBatch(ctx, b).Close()
	})
	if err != nil {
		return uuid.Nil, err
	}
	platform.OffersAnswered.WithLabelValues("accepted").Inc()
	platform.DispatchLatency.Observe(waited)
	s.notify.Notify(ctx, events.OrderTopic(orderID))
	return orderID, nil
}

// Reject frees the slot and immediately re-queues the order for the next rider.
func (s *Offers) Reject(ctx context.Context, riderID, offerID uuid.UUID) error {
	var orderID uuid.UUID
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) (err error) {
		if orderID, _, _, err = s.lockOffer(ctx, tx, riderID, offerID); err != nil {
			return err
		}
		if _, _, err = ResolvePendingOffer(ctx, tx, orderID, "REJECTED"); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `UPDATE dispatch_jobs SET status = 'QUEUED', next_attempt_at = now(), updated_at = now()
			WHERE order_id = $1`, orderID); err != nil {
			return err
		}
		return events.Append(ctx, tx, orderID, events.OfferRejected, map[string]any{"rider_id": riderID, "offer_id": offerID})
	})
	if err != nil {
		return err
	}
	platform.OffersAnswered.WithLabelValues("rejected").Inc()
	// If this enqueue is lost the scheduler finds the due job within a tick.
	_ = s.queue.Enqueue(ctx, orderID)
	return nil
}
