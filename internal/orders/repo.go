// Package orders owns order creation and the order state machine.
package orders

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"tomatolive/internal/domain"
)

// Querier is satisfied by both a pool and a transaction.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// The rider is derived from rider_assignments (never copied onto orders), and
// items are aggregated in the same query, so listing orders is not N+1.
const selectOrder = `
	SELECT o.id, o.status, o.total_paise, o.currency, o.payment_status, o.customer_id, o.restaurant_id,
	       a.rider_id, a.assigned_at, o.drop_lat, o.drop_lng, r.lat, r.lng, r.prep_minutes, o.cancel_reason,
	       o.created_at, o.paid_at, o.accepted_at, o.ready_at, o.picked_up_at, o.delivered_at, o.cancelled_at,
	       (SELECT jsonb_agg(jsonb_build_object('menu_item_id', i.menu_item_id, 'name', i.name, 'quantity', i.quantity,
	               'unit_price', round(i.unit_price_paise / 100.0, 2)) ORDER BY i.name, i.id)
	        FROM order_items i WHERE i.order_id = o.id)
	FROM orders o
	JOIN restaurants r ON r.id = o.restaurant_id
	LEFT JOIN rider_assignments a ON a.order_id = o.id AND a.status <> 'CANCELLED' `

func scanOrder(row pgx.CollectableRow) (domain.Order, error) {
	var o domain.Order
	var items []byte
	err := row.Scan(&o.ID, &o.Status, &o.Total, &o.Currency, &o.PaymentStatus, &o.CustomerID, &o.RestaurantID,
		&o.RiderID, &o.AssignedAt, &o.Dropoff.Lat, &o.Dropoff.Lng, &o.Pickup.Lat, &o.Pickup.Lng, &o.PrepMinutes,
		&o.CancelReason, &o.CreatedAt, &o.PaidAt, &o.AcceptedAt, &o.ReadyAt, &o.PickedUpAt, &o.DeliveredAt,
		&o.CancelledAt, &items)
	if err == nil && items != nil {
		err = json.Unmarshal(items, &o.Items)
	}
	return o, err
}

func Load(ctx context.Context, q Querier, id uuid.UUID) (domain.Order, error) {
	rows, err := q.Query(ctx, selectOrder+`WHERE o.id = $1`, id)
	if err != nil {
		return domain.Order{}, err
	}
	return one(rows)
}

func queueLoad(b *pgx.Batch, id uuid.UUID, o *domain.Order) {
	b.Queue(selectOrder+`WHERE o.id = $1`, id).Query(func(rows pgx.Rows) (err error) {
		*o, err = one(rows)
		return err
	})
}

func one(rows pgx.Rows) (domain.Order, error) {
	o, err := pgx.CollectExactlyOneRow(rows, scanOrder)
	if errors.Is(err, pgx.ErrNoRows) {
		return o, domain.ErrOrderNotFound
	}
	return o, err
}

// lock takes the order row lock and then reads the order in a fresh statement,
// so the caller sees everything committed before it got the lock.
func lock(ctx context.Context, tx pgx.Tx, id uuid.UUID) (domain.Order, error) {
	var o domain.Order
	b := &pgx.Batch{} // two statements in one round trip
	b.Queue(`SELECT 1 FROM orders WHERE id = $1 FOR UPDATE`, id)
	queueLoad(b, id, &o)
	err := tx.SendBatch(ctx, b).Close()
	return o, err
}
