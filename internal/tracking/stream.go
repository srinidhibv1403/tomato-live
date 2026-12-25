package tracking

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tomatolive/internal/domain"
	"tomatolive/internal/events"
	"tomatolive/internal/orders"
	"tomatolive/internal/riders"
)

// Update is the payload of every tracking event. Each one is a complete
// snapshot, so a client can render from any single event.
type Update struct {
	Type      string           `json:"type"`
	OrderID   uuid.UUID        `json:"order_id"`
	Status    domain.Status    `json:"status"`
	RiderID   *uuid.UUID       `json:"rider_id"`
	Location  *riders.Location `json:"location"`
	ETA       *ETA             `json:"eta"`
	Data      json.RawMessage  `json:"data,omitempty"`
	Timestamp time.Time        `json:"timestamp"`
}

// Emit writes one SSE frame. An empty id leaves the client's last id unchanged.
type Emit func(event, id string, data any) error

type Tracker struct {
	db        *pgxpool.Pool
	hub       *Hub
	eta       *Estimator
	Heartbeat time.Duration
}

func NewTracker(db *pgxpool.Pool, h *Hub, e *Estimator) *Tracker {
	return &Tracker{db, h, e, 15 * time.Second}
}

// etaStep is the change that makes a new ETA worth its own event.
const etaStep = 30

type timelineRow struct {
	ID        int64
	Type      string
	Data      json.RawMessage
	CreatedAt time.Time
}

// Stream sends a snapshot and then live updates until the order is finished,
// the client leaves (ctx) or the server shuts down.
//
// Durable events come from the order_events table; Pub/Sub only says "look
// now". Ids are "<order_events.id>-<unix ms>", so a client reconnecting with
// Last-Event-ID resumes exactly after the last durable event it saw.
func (t *Tracker) Stream(ctx context.Context, orderID uuid.UUID, lastID string, emit Emit) error {
	sub := t.hub.NewSub()
	defer sub.Close()
	if err := sub.Add(ctx, events.OrderTopic(orderID)); err != nil {
		return err
	}
	seqPart, _, _ := strings.Cut(lastID, "-")
	seq, _ := strconv.ParseInt(seqPart, 10, 64)
	resumed := seq > 0

	var o domain.Order
	var riderTopic string
	lastETA := math.MinInt
	id := func() string { return fmt.Sprintf("%d-%d", seq, time.Now().UnixMilli()) }

	send := func(event string, u Update) error {
		eta, loc, err := t.eta.For(ctx, o)
		if err != nil {
			return err
		}
		u.OrderID, u.RiderID, u.ETA, u.Location = o.ID, o.RiderID, eta, loc
		if u.Status == "" {
			u.Status = o.Status
		}
		if err := emit(event, id(), u); err != nil || eta == nil {
			return err
		}
		if d := eta.Seconds - lastETA; lastETA == math.MinInt || d >= etaStep || d <= -etaStep {
			lastETA = eta.Seconds
			u.Type, u.Data, u.Timestamp = "ETA_UPDATED", nil, time.Now().UTC()
			return emit("eta", id(), u)
		}
		return nil
	}

	// catchUp reloads the order and emits durable events the client has not seen.
	catchUp := func(emitEvents bool) error {
		var err error
		if o, err = orders.Load(ctx, t.db, orderID); err != nil {
			return err
		}
		want := ""
		if o.RiderID != nil && !o.Status.Terminal() {
			want = events.LocationTopic(*o.RiderID)
		}
		if want != riderTopic {
			if riderTopic != "" {
				sub.Remove(riderTopic)
			}
			riderTopic = want
			if want != "" {
				if err := sub.Add(ctx, want); err != nil {
					return err
				}
			}
		}
		rows, err := t.db.Query(ctx, `SELECT id, type, data, created_at FROM order_events
			WHERE order_id = $1 AND id > $2 AND public ORDER BY id`, orderID, seq)
		if err != nil {
			return err
		}
		evs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[timelineRow])
		if err != nil {
			return err
		}
		for _, ev := range evs {
			seq = ev.ID
			if !emitEvents {
				continue
			}
			var d struct {
				Status domain.Status `json:"status"`
			}
			_ = json.Unmarshal(ev.Data, &d)
			name := "delivery"
			if ev.Type == events.StatusChanged {
				name = "status"
			}
			if err := send(name, Update{Type: ev.Type, Status: d.Status, Data: ev.Data, Timestamp: ev.CreatedAt}); err != nil {
				return err
			}
		}
		return nil
	}

	// A new client gets the current state; a returning one gets what it missed.
	if err := catchUp(resumed); err != nil {
		return err
	}
	if err := send("status", Update{Type: "SNAPSHOT", Timestamp: time.Now().UTC()}); err != nil {
		return err
	}

	beat := time.NewTicker(t.Heartbeat)
	defer beat.Stop()
	for !o.Status.Terminal() {
		var err error
		select {
		case <-ctx.Done():
			return nil
		case <-t.hub.Done():
			return nil
		case <-beat.C:
			if err = emit("heartbeat", "", map[string]any{"timestamp": time.Now().UTC()}); err == nil {
				err = catchUp(true) // self-heals a lost nudge
			}
		case m := <-sub.C:
			switch {
			case m.Topic != riderTopic:
				err = catchUp(true)
			case m.Payload != "":
				err = send("location", Update{Type: "RIDER_LOCATION", Timestamp: time.Now().UTC()})
			}
		}
		if err != nil {
			return err
		}
	}
	return emit("end", id(), map[string]any{"order_id": o.ID, "status": o.Status, "timestamp": time.Now().UTC()})
}

// StreamOffers tells a rider's app immediately when an offer arrives.
func (t *Tracker) StreamOffers(ctx context.Context, riderID uuid.UUID, pending func() (any, error), emit Emit) error {
	sub := t.hub.NewSub()
	defer sub.Close()
	if err := sub.Add(ctx, events.OfferTopic(riderID)); err != nil {
		return err
	}
	beat := time.NewTicker(t.Heartbeat)
	defer beat.Stop()
	for {
		v, err := pending()
		if err != nil {
			return err
		}
		if err := emit("offers", strconv.FormatInt(time.Now().UnixMilli(), 10), v); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.hub.Done():
			return nil
		case <-beat.C:
		case <-sub.C:
		}
	}
}
