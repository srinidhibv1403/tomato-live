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
		WHERE rider_id = $1 AND status = 'PENDING' AND expires_at > now() ORDER BY created_at`, riderID)
	if err != nil {
		return nil, err
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByName[Offer])
	if out == nil {
		out = []Offer{}
	}
	return out, err
}

// lockOffer takes the locks every order-changing transaction takes, in the
// same order (order row, then offer row), so these paths cannot deadlock.
// It returns the database time at which the offer was found to be live.
func (s *Offers) lockOffer(ctx context.Context, tx pgx.Tx, riderID, offerID uuid.UUID) (orderID uuid.UUID, at time.Time, err error) {
	var owner uuid.UUID
	err = tx.QueryRow(ctx, `SELECT order_id, rider_id FROM rider_offers WHERE id = $1`, offerID).Scan(&orderID, &owner)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && owner != riderID) {
		return uuid.Nil, at, domain.ErrOfferNotFound
	}
	if err != nil {
		return uuid.Nil, at, err
	}
	var status domain.Status
	if err = tx.QueryRow(ctx, `SELECT status FROM orders WHERE id = $1 FOR UPDATE`, orderID).Scan(&status); err != nil {
		return uuid.Nil, at, err
	}

	// clock_timestamp(), not now(): now() is frozen at transaction start, so a
	// request that waited for the lock could otherwise accept an expired offer.
	var offerStatus string
	var expiresAt time.Time
	if err = tx.QueryRow(ctx, `SELECT status, expires_at, clock_timestamp()
		FROM rider_offers WHERE id = $1 FOR UPDATE`, offerID).Scan(&offerStatus, &expiresAt, &at); err != nil {
		return uuid.Nil, at, err
	}
	switch {
	case offerStatus == "EXPIRED", offerStatus == "PENDING" && !at.Before(expiresAt):
		return uuid.Nil, at, domain.ErrOfferExpired
	case offerStatus != "PENDING":
		return uuid.Nil, at, domain.ErrOfferResolved
	case status != domain.Ready:
		return uuid.Nil, at, domain.ErrNotDispatching
	}
	return orderID, at, nil
}

// Accept turns a live offer into the order's single assignment. The capacity
// slot was reserved when the offer was made and is carried over, so the
// reserved_slots counter does not change here.
func (s *Offers) Accept(ctx context.Context, riderID, offerID uuid.UUID) (uuid.UUID, error) {
	var orderID uuid.UUID
	var waited float64
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) (err error) {
		var decidedAt time.Time
		if orderID, decidedAt, err = s.lockOffer(ctx, tx, riderID, offerID); err != nil {
			return err
		}
		var assigned bool
		if err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM rider_assignments
			WHERE order_id = $1 AND status <> 'CANCELLED')`, orderID).Scan(&assigned); err != nil {
			return err
		}
		if assigned {
			return domain.ErrAssigned
		}
		// Defence in depth: lock the rider and recount from the source rows
		// rather than trusting the reservation counter alone.
		var free bool
		if err = tx.QueryRow(ctx, `UPDATE riders r SET offers_accepted = offers_accepted + 1 WHERE id = $1
			RETURNING is_active AND (SELECT count(*) FROM rider_assignments a
				WHERE a.rider_id = r.id AND a.status = 'ACTIVE') < capacity`, riderID).Scan(&free); err != nil {
			return err
		}
		if !free {
			return domain.ErrCapacity
		}
		if _, err = tx.Exec(ctx, `UPDATE rider_offers SET status = 'ACCEPTED', resolved_at = $2
			WHERE id = $1`, offerID, decidedAt); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `INSERT INTO rider_assignments (id, order_id, rider_id, offer_id)
			VALUES ($1,$2,$3,$4)`, uuid.New(), orderID, riderID, offerID); err != nil {
			return err
		}
		if err = tx.QueryRow(ctx, `UPDATE dispatch_jobs j SET status = 'DONE', updated_at = now() FROM orders o
			WHERE j.order_id = $1 AND o.id = j.order_id RETURNING extract(epoch FROM $2::timestamptz - o.ready_at)::float8`,
			orderID, decidedAt).Scan(&waited); err != nil {
			return err
		}
		return events.Append(ctx, tx, orderID, events.RiderAssigned, map[string]any{"rider_id": riderID})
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
		if orderID, _, err = s.lockOffer(ctx, tx, riderID, offerID); err != nil {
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
