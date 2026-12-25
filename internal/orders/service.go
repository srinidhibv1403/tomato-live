package orders

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tomatolive/internal/domain"
	"tomatolive/internal/events"
	"tomatolive/internal/riders"
)

type Service struct {
	db     *pgxpool.Pool
	notify events.Notifier
	queue  riders.Enqueuer
	log    *slog.Logger
}

func NewService(db *pgxpool.Pool, n events.Notifier, q riders.Enqueuer, log *slog.Logger) *Service {
	return &Service{db, n, q, log}
}

type ItemInput struct {
	MenuItemID string        `json:"menu_item_id"`
	Name       string        `json:"name"`
	Quantity   int           `json:"quantity"`
	Price      *domain.Money `json:"price"` // honoured only for evaluation restaurants
}

type CreateInput struct {
	RestaurantID uuid.UUID     `json:"restaurant_id"`
	Items        []ItemInput   `json:"items"`
	Dropoff      *domain.Point `json:"dropoff"`
}

// defaultOpenItemPrice prices free-form items on evaluation restaurants.
const defaultOpenItemPrice domain.Money = 100_00

// HashRequest fingerprints a JSON body independent of whitespace and key order.
func HashRequest(raw []byte) (string, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		return "", err
	}
	canon, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canon)
	return hex.EncodeToString(sum[:]), nil
}

// Create places an order exactly once per (customer, key). The key row, the
// order and the stored response commit together, so there is no state in which
// a key exists without its order. replayed reports an idempotent retry.
func (s *Service) Create(ctx context.Context, customer uuid.UUID, key, hash string, in CreateInput) (resp json.RawMessage, replayed bool, err error) {
	orderID := uuid.New()
	err = pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		drop, err := s.dropoff(ctx, tx, customer, in.Dropoff)
		if err != nil {
			return err
		}
		// A concurrent request with the same key blocks here on the unique
		// index until the first commits, then sees the conflict.
		tag, err := tx.Exec(ctx, `INSERT INTO idempotency_keys (customer_id, key, request_hash, order_id, response)
			VALUES ($1,$2,$3,$4,'{}') ON CONFLICT DO NOTHING`, customer, key, hash, orderID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			var prev string
			if err := tx.QueryRow(ctx, `SELECT request_hash, response FROM idempotency_keys
				WHERE customer_id = $1 AND key = $2`, customer, key).Scan(&prev, &resp); err != nil {
				return err
			}
			if prev != hash {
				return domain.E(409, "IDEMPOTENCY_KEY_REUSED", "This Idempotency-Key was already used with a different request.")
			}
			replayed = true
			return nil
		}

		items, total, err := s.price(ctx, tx, in)
		if err != nil {
			return err
		}
		if drop == nil {
			return domain.Invalid("dropoff {lat,lng} is required because the customer has no default address.")
		}
		if _, err = tx.Exec(ctx, `INSERT INTO orders (id, customer_id, restaurant_id, total_paise, drop_lat, drop_lng)
			VALUES ($1,$2,$3,$4,$5,$6)`, orderID, customer, in.RestaurantID, int64(total), drop.Lat, drop.Lng); err != nil {
			return err
		}
		batch := &pgx.Batch{}
		for _, it := range items {
			batch.Queue(`INSERT INTO order_items (id, order_id, menu_item_id, name, quantity, unit_price_paise)
				VALUES ($1,$2,$3,$4,$5,$6)`, uuid.New(), orderID, it.MenuItemID, it.Name, it.Quantity, int64(it.UnitPrice))
		}
		if err = tx.SendBatch(ctx, batch).Close(); err != nil {
			return err
		}
		if err = events.Append(ctx, tx, orderID, events.OrderPlaced, map[string]any{"status": domain.Placed}); err != nil {
			return err
		}
		o, err := Load(ctx, tx, orderID)
		if err != nil {
			return err
		}
		if resp, err = json.Marshal(o); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE idempotency_keys SET response = $3 WHERE customer_id = $1 AND key = $2`,
			customer, key, resp)
		return err
	})
	return resp, replayed, err
}

// dropoff also proves that the token's customer really exists.
func (s *Service) dropoff(ctx context.Context, tx pgx.Tx, customer uuid.UUID, in *domain.Point) (*domain.Point, error) {
	var lat, lng *float64
	err := tx.QueryRow(ctx, `SELECT default_lat, default_lng FROM customers WHERE id = $1`, customer).Scan(&lat, &lng)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.E(403, "UNKNOWN_CUSTOMER", "This customer account does not exist.")
	}
	if err != nil {
		return nil, err
	}
	if in != nil {
		if !in.Valid() {
			return nil, domain.Invalid("dropoff coordinates are out of range.")
		}
		return in, nil
	}
	if lat == nil || lng == nil {
		return nil, nil
	}
	return &domain.Point{Lat: *lat, Lng: *lng}, nil
}

// price resolves every item against the restaurant's menu and sums the total
// on the server. Client-sent totals are never read.
func (s *Service) price(ctx context.Context, tx pgx.Tx, in CreateInput) ([]domain.Item, domain.Money, error) {
	if len(in.Items) == 0 || len(in.Items) > 50 {
		return nil, 0, domain.Invalid("An order needs between 1 and 50 items.")
	}
	var open, openItems bool
	err := tx.QueryRow(ctx, `SELECT is_open, allow_open_items FROM restaurants WHERE id = $1`, in.RestaurantID).Scan(&open, &openItems)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, 0, domain.E(404, "RESTAURANT_NOT_FOUND", "Restaurant not found.")
	}
	if err != nil {
		return nil, 0, err
	}
	if !open {
		return nil, 0, domain.E(409, "RESTAURANT_CLOSED", "The restaurant is closed.")
	}
	rows, err := tx.Query(ctx, `SELECT id, name, price_paise FROM menu_items WHERE restaurant_id = $1 AND available`, in.RestaurantID)
	if err != nil {
		return nil, 0, err
	}
	menu := map[string]domain.Item{} // by id and by lower-case name
	for rows.Next() {
		var id uuid.UUID
		var it domain.Item
		if err := rows.Scan(&id, &it.Name, &it.UnitPrice); err != nil {
			return nil, 0, err
		}
		it.MenuItemID = &id
		menu[id.String()], menu[strings.ToLower(it.Name)] = it, it
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}

	var total domain.Money
	out := make([]domain.Item, 0, len(in.Items))
	for i, req := range in.Items {
		if req.Quantity < 1 || req.Quantity > 100 {
			return nil, 0, domain.Invalid(fmt.Sprintf("items[%d].quantity must be between 1 and 100.", i))
		}
		it, ok := menu[strings.ToLower(req.MenuItemID)]
		if !ok && req.MenuItemID == "" {
			it, ok = menu[strings.ToLower(req.Name)]
		}
		if !ok {
			if !openItems {
				return nil, 0, domain.Invalid(fmt.Sprintf("items[%d] is not on this restaurant's menu.", i))
			}
			it = domain.Item{Name: req.Name, UnitPrice: defaultOpenItemPrice}
			if it.Name == "" {
				it.Name = req.MenuItemID
			}
			if req.Price != nil {
				it.UnitPrice = *req.Price
			}
			if it.Name == "" || len(it.Name) > 200 || it.UnitPrice <= 0 || it.UnitPrice > domain.MaxMoney/100 {
				return nil, 0, domain.Invalid(fmt.Sprintf("items[%d] needs a name and a sensible positive price.", i))
			}
		}
		it.Quantity = req.Quantity
		total += it.UnitPrice * domain.Money(req.Quantity)
		out = append(out, it)
	}
	if total > domain.MaxMoney {
		return nil, 0, domain.Invalid("The order total is too large.")
	}
	return out, total, nil
}

// Get returns the persisted order if the actor may see it.
func (s *Service) Get(ctx context.Context, a domain.Actor, id uuid.UUID) (domain.Order, error) {
	o, err := Load(ctx, s.db, id)
	if err != nil || o.VisibleTo(a) {
		return o, err
	}
	if a.Role == domain.RoleRider { // a rider may inspect an order while it is offered to them
		var offered bool
		err = s.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM rider_offers WHERE order_id = $1 AND rider_id = $2
			AND status = 'PENDING' AND expires_at > now())`, id, a.ID).Scan(&offered)
		if err != nil || offered {
			return o, err
		}
	}
	return domain.Order{}, domain.ErrForbidden
}

// List returns the actor's most recent orders.
func (s *Service) List(ctx context.Context, a domain.Actor, status string, limit int) ([]domain.Order, error) {
	col := map[domain.Role]string{domain.RoleCustomer: "o.customer_id", domain.RoleRestaurant: "o.restaurant_id", domain.RoleRider: "a.rider_id"}[a.Role]
	where, args := `WHERE ($1 = '' OR o.status = $1) `, []any{status, limit}
	if a.Role != domain.RoleAdmin {
		if col == "" {
			return nil, domain.ErrForbidden
		}
		where += "AND " + col + " = $3 "
		args = append(args, a.ID)
	}
	rows, err := s.db.Query(ctx, selectOrder+where+`ORDER BY o.created_at DESC LIMIT $2`, args...)
	if err != nil {
		return nil, err
	}
	out, err := pgx.CollectRows(rows, scanOrder)
	if out == nil {
		out = []domain.Order{}
	}
	return out, err
}

var stamp = map[domain.Status]string{
	domain.Accepted: "accepted_at", domain.Ready: "ready_at", domain.PickedUp: "picked_up_at",
	domain.Delivered: "delivered_at", domain.Cancelled: "cancelled_at",
}

// SetStatus applies one state-machine transition. The order row lock makes
// concurrent transitions queue up; the loser re-reads and fails the check.
func (s *Service) SetStatus(ctx context.Context, a domain.Actor, id uuid.UUID, to domain.Status, reason string) (domain.Order, error) {
	var o domain.Order
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) (err error) {
		if o, err = lock(ctx, tx, id); err != nil {
			return err
		}
		if !o.VisibleTo(a) {
			return domain.ErrForbidden
		}
		from := o.Status
		if err = domain.CheckTransition(a.Role, from, to); err != nil {
			return err
		}
		if to == domain.Accepted && o.PaymentStatus != "PAID" {
			return domain.ErrUnpaid // applies to admins too
		}
		if to == domain.PickedUp && o.RiderID == nil {
			return domain.E(409, "RIDER_NOT_ASSIGNED", "No rider has accepted this order yet.")
		}
		if a.Role == domain.RoleAdmin {
			if strings.TrimSpace(reason) == "" {
				return domain.Invalid("An admin override needs a reason.")
			}
			detail, _ := json.Marshal(map[string]any{"from": from, "to": to, "reason": reason})
			if _, err = tx.Exec(ctx, `INSERT INTO audit_logs (actor_id, action, entity_id, detail)
				VALUES ($1,'ORDER_STATUS_OVERRIDE',$2,$3)`, a.ID, id, detail); err != nil {
				return err
			}
		}
		b := &pgx.Batch{} // one round trip
		b.Queue(`UPDATE orders SET status = $2, `+stamp[to]+` = now() WHERE id = $1`, id, to)
		if to == domain.Delivered || to == domain.Cancelled {
			// Their side effects build on the new status, so it goes first.
			if err = tx.SendBatch(ctx, b).Close(); err != nil {
				return err
			}
			if err = s.sideEffects(ctx, tx, id, to, reason); err != nil {
				return err
			}
			b = &pgx.Batch{}
		}
		if to == domain.Ready {
			// The short delay avoids a duplicate wake-up from the scheduler in the normal case.
			b.Queue(`INSERT INTO dispatch_jobs (order_id, next_attempt_at) VALUES ($1, now() + interval '3 seconds')`, id)
		}
		if err = events.Queue(b, id, events.StatusChanged, map[string]any{"from": from, "status": to, "by": a.Role}); err != nil {
			return err
		}
		queueLoad(b, id, &o)
		return tx.SendBatch(ctx, b).Close()
	})
	if err != nil {
		return domain.Order{}, err
	}
	if to == domain.Ready { // before the customer's update: a rider should not wait for it
		// Only a wake-up: the job row is already durable, so if Redis is down the
		// scheduler dispatches the order once Redis returns.
		if err := s.queue.Enqueue(ctx, id); err != nil {
			s.log.Warn("enqueue failed; scheduler will recover", "order_id", id, "err", err)
		}
	}
	s.notify.Notify(ctx, events.OrderTopic(id))
	return o, nil
}

func (s *Service) sideEffects(ctx context.Context, tx pgx.Tx, id uuid.UUID, to domain.Status, reason string) error {
	switch to {
	case domain.Delivered:
		return riders.EndAssignment(ctx, tx, id, "COMPLETED")
	case domain.Cancelled:
		// An order has a pending offer or an active assignment, never both, so
		// at most one rider row is touched.
		if _, _, err := riders.ResolvePendingOffer(ctx, tx, id, "CANCELLED"); err != nil {
			return err
		}
		if err := riders.EndAssignment(ctx, tx, id, "CANCELLED"); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE dispatch_jobs SET status = 'DONE', updated_at = now() WHERE order_id = $1`, id); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE orders SET cancel_reason = NULLIF($2,''),
			payment_status = CASE payment_status WHEN 'PAID' THEN 'REFUND_PENDING' ELSE payment_status END
			WHERE id = $1`, id, reason)
		return err
	}
	return nil
}
