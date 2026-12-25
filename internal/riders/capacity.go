package riders

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// TryReserve takes one capacity slot. The predicate is re-evaluated by
// PostgreSQL after it waits for the row lock, so when two orders race for the
// last slot exactly one UPDATE matches. Returns false when the rider is full.
// at is the database time of the reservation, from which the offer's lifetime runs.
func TryReserve(ctx context.Context, tx pgx.Tx, riderID uuid.UUID) (ok bool, at time.Time, err error) {
	err = tx.QueryRow(ctx, `UPDATE riders
		SET reserved_slots = reserved_slots + 1, offers_total = offers_total + 1
		WHERE id = $1 AND is_active AND reserved_slots < capacity RETURNING clock_timestamp()`, riderID).Scan(&at)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, at, nil
	}
	return err == nil, at, err
}

func release(ctx context.Context, tx pgx.Tx, riderID uuid.UUID) error {
	_, err := tx.Exec(ctx, `UPDATE riders SET reserved_slots = reserved_slots - 1 WHERE id = $1`, riderID)
	return err
}

// ResolvePendingOffer closes the order's live offer with the given status and
// frees its slot. The slot is released only if this call performed the
// PENDING -> x change, which is what makes release idempotent.
// The caller must hold the order row lock.
func ResolvePendingOffer(ctx context.Context, tx pgx.Tx, orderID uuid.UUID, status string) (rider uuid.UUID, ok bool, err error) {
	err = tx.QueryRow(ctx, `UPDATE rider_offers SET status = $2, resolved_at = clock_timestamp()
		WHERE order_id = $1 AND status = 'PENDING' RETURNING rider_id`, orderID, status).Scan(&rider)
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, false, nil
	}
	if err != nil {
		return uuid.Nil, false, fmt.Errorf("resolve offer: %w", err)
	}
	return rider, true, release(ctx, tx, rider)
}

// EndAssignment completes or cancels the active assignment and frees its slot,
// with the same exactly-once guard. The caller must hold the order row lock.
func EndAssignment(ctx context.Context, tx pgx.Tx, orderID uuid.UUID, status string) error {
	var rider uuid.UUID
	err := tx.QueryRow(ctx, `UPDATE rider_assignments SET status = $2, ended_at = now()
		WHERE order_id = $1 AND status = 'ACTIVE' RETURNING rider_id`, orderID, status).Scan(&rider)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("end assignment: %w", err)
	}
	return release(ctx, tx, rider)
}
