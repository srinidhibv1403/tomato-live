// Package events records the durable order timeline and nudges live listeners.
package events

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
)

// Timeline event types. Public ones are shown to customers over SSE.
const (
	OrderPlaced     = "ORDER_PLACED"
	PaymentVerified = "PAYMENT_VERIFIED"
	StatusChanged   = "STATUS_CHANGED"
	RiderAssigned   = "RIDER_ASSIGNED"

	OfferCreated   = "OFFER_CREATED"
	OfferExpired   = "OFFER_EXPIRED"
	OfferRejected  = "OFFER_REJECTED"
	DispatchFailed = "DISPATCH_FAILED"
)

var public = map[string]bool{OrderPlaced: true, PaymentVerified: true, StatusChanged: true, RiderAssigned: true}

// Append writes a timeline row inside the caller's transaction, so the timeline
// can never disagree with the state change it describes. Callers hold the order
// row lock, which makes ids monotonic per order in commit order.
func Append(ctx context.Context, tx pgx.Tx, orderID uuid.UUID, typ string, data map[string]any) error {
	b := &pgx.Batch{}
	if err := Queue(b, orderID, typ, data); err != nil {
		return err
	}
	return tx.SendBatch(ctx, b).Close()
}

// Queue is Append for a batch, which sends several statements in one round trip.
func Queue(b *pgx.Batch, orderID uuid.UUID, typ string, data map[string]any) error {
	if data == nil {
		data = map[string]any{}
	}
	raw, err := json.Marshal(data)
	if err != nil {
		return err
	}
	b.Queue(`INSERT INTO order_events (order_id, type, public, data) VALUES ($1,$2,$3,$4)`,
		orderID, typ, public[typ], raw)
	return nil
}

// Topics used on Redis Pub/Sub.
func OrderTopic(id uuid.UUID) string    { return "order:" + id.String() }
func LocationTopic(id uuid.UUID) string { return "loc:" + id.String() }

// OffersTopic carries the id of each rider who got an offer. One topic for all
// riders keeps the number of subscriptions independent of how many are online.
const OffersTopic = "offers"

// Notifier publishes best-effort nudges after commit. Losing one is harmless:
// listeners re-read PostgreSQL on every nudge and also on every SSE heartbeat.
type Notifier struct {
	Redis  *redis.Client
	Prefix string
	Log    *slog.Logger
}

func (n Notifier) Notify(ctx context.Context, topic string) { n.Send(ctx, topic, "") }

// Send is Notify with a payload that says what to re-read.
func (n Notifier) Send(ctx context.Context, topic, payload string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	if err := n.Redis.Publish(ctx, n.Prefix+topic, payload).Err(); err != nil {
		n.Log.Warn("pubsub publish failed", "topic", topic, "err", err)
	}
}
