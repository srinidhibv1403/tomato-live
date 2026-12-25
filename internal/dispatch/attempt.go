package dispatch

import (
	"context"
	"encoding/json"
	"math"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"tomatolive/internal/riders"
)

// Attempt explains one dispatch decision: who was considered, and what
// happened to each of them.
type Attempt struct {
	ID             int64           `json:"id"`
	Outcome        Outcome         `json:"outcome"`
	Retry          int             `json:"retry"` // fruitless attempts before this one
	RadiusKM       float64         `json:"radius_km"`
	Total          int             `json:"candidates_total"`
	Candidates     json.RawMessage `json:"candidates"`
	RiderID        *uuid.UUID      `json:"rider_id"`
	OfferID        *uuid.UUID      `json:"offer_id"`
	OfferExpiresAt *time.Time      `json:"offer_expires_at"`
	SinceReadyMS   int64           `json:"since_ready_ms"`
	CreatedAt      time.Time       `json:"created_at"`

	seen   []considered
	result map[uuid.UUID]string
	tally  map[string]int
	online int
}

type considered struct {
	RiderID       uuid.UUID `json:"rider_id"`
	DistanceKM    float64   `json:"distance_km"`
	Online        bool      `json:"online"`
	LocationAge   *float64  `json:"location_age_seconds"`
	Capacity      int       `json:"capacity"`
	ReservedSlots int       `json:"reserved_slots"`
	// selected, not_nearest, stale_location, or the reason for exclusion:
	// offline, at_capacity, inactive, declined_this_order, missed_this_order,
	// slot_just_taken, unknown_rider.
	Result string `json:"result"`
}

// maxRecorded bounds the size of a stored attempt. The chosen rider is always kept.
const maxRecorded = 20

// observe notes every candidate, nearest first, with its result so far.
func (a *Attempt) observe(cands []riders.Candidate, known map[uuid.UUID]facts, ranked []Scored) {
	a.Total = len(cands)
	a.result = make(map[uuid.UUID]string, len(cands))
	fresh := false
	for _, s := range ranked {
		fresh = fresh || !s.Silent
	}
	for _, s := range ranked {
		a.result[s.RiderID] = "not_nearest"
		if s.Silent && fresh {
			a.result[s.RiderID] = "stale_location"
		}
	}
	for _, c := range cands {
		f, ok := known[c.RiderID]
		row := considered{RiderID: c.RiderID, DistanceKM: round(c.DistanceKM), Online: !c.Offline, Capacity: f.Capacity, ReservedSlots: f.Reserved}
		if !c.Offline {
			a.online++
			age := math.Round(time.Since(c.Location.ReceivedAt).Seconds()*10) / 10
			row.LocationAge = &age
		}
		switch {
		case !ok:
			a.result[c.RiderID] = "unknown_rider"
		case c.Offline:
			a.result[c.RiderID] = "offline"
		case f.Excluded != "":
			a.result[c.RiderID] = f.Excluded
		}
		a.seen = append(a.seen, row)
	}
}

// decided is false when a wake-up found nothing to do.
func (a *Attempt) decided() bool { return a.Outcome != NotNeeded && a.Outcome != Outstanding }

// record queues the attempt for the transaction that acts on it. An order that
// waits for a rider is retried every few seconds, so those attempts are stored
// only at retry 0, 1, 3, 7, 15, ... and at the end. The log has all of them.
func record(w *pgx.Batch, orderID uuid.UUID, a *Attempt) error {
	if !a.decided() {
		return nil
	}
	a.tally = map[string]int{}
	rows := make([]considered, 0, maxRecorded+1)
	for i, c := range a.seen {
		c.Result = a.result[c.RiderID]
		a.tally[c.Result]++
		if i < maxRecorded || c.Result == "selected" {
			rows = append(rows, c)
		}
	}
	since := func(row pgx.Row) error { return row.Scan(&a.SinceReadyMS) }
	n := a.Retry + 1
	if a.Outcome == NoRider && n&(n-1) != 0 {
		w.Queue(`SELECT `+sinceReady+` FROM orders WHERE id = $1`, orderID).QueryRow(since)
		return nil
	}
	b, err := json.Marshal(rows)
	if err != nil {
		return err
	}
	w.Queue(`INSERT INTO dispatch_attempts (order_id, outcome, retry, radius_km, candidates_total, candidates,
			rider_id, offer_id, offer_expires_at, since_ready_ms)
		SELECT id, $2, $3, $4, $5, $6, $7, $8, $9, `+sinceReady+` FROM orders WHERE id = $1
		RETURNING since_ready_ms`,
		orderID, a.Outcome, a.Retry, a.RadiusKM, a.Total, b, a.RiderID, a.OfferID, a.OfferExpiresAt).QueryRow(since)
	return nil
}

const sinceReady = `(extract(epoch FROM clock_timestamp() - ready_at) * 1000)::bigint`

// Attempts lists the stored decisions for an order, oldest first.
func (e *Engine) Attempts(ctx context.Context, orderID uuid.UUID) ([]Attempt, error) {
	rows, err := e.db.Query(ctx, `SELECT id, outcome, retry, radius_km, candidates_total, candidates, rider_id, offer_id,
		offer_expires_at, since_ready_ms, created_at FROM dispatch_attempts WHERE order_id = $1 ORDER BY id`, orderID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (a Attempt, err error) {
		err = row.Scan(&a.ID, &a.Outcome, &a.Retry, &a.RadiusKM, &a.Total, &a.Candidates, &a.RiderID, &a.OfferID,
			&a.OfferExpiresAt, &a.SinceReadyMS, &a.CreatedAt)
		return a, err
	})
}

// Latency is the timing of one order's dispatch.
type Latency struct {
	ReadyAt          *time.Time `json:"ready_at"`
	FirstOfferAt     *time.Time `json:"first_offer_at"`
	AcceptedAt       *time.Time `json:"accepted_at"`
	ReadyToOffer     *float64   `json:"ready_to_first_offer_seconds"`
	ReadyToAccepted  *float64   `json:"ready_to_accepted_seconds"`
	JobStatus        *string    `json:"job_status"`
	PublishFailures  *int       `json:"publish_failures"`
	LastPublishError *string    `json:"last_error"`
}

func (e *Engine) Latency(ctx context.Context, orderID uuid.UUID) (l Latency, err error) {
	err = e.db.QueryRow(ctx, `SELECT o.ready_at, j.first_offer_at, a.assigned_at,
			extract(epoch FROM j.first_offer_at - o.ready_at)::float8, extract(epoch FROM a.assigned_at - o.ready_at)::float8,
			j.status, j.publish_failures, j.last_error
		FROM (SELECT $1::uuid AS id) want LEFT JOIN orders o ON o.id = want.id LEFT JOIN dispatch_jobs j ON j.order_id = o.id
		LEFT JOIN rider_assignments a ON a.order_id = o.id AND a.status <> 'CANCELLED'`, orderID).
		Scan(&l.ReadyAt, &l.FirstOfferAt, &l.AcceptedAt, &l.ReadyToOffer, &l.ReadyToAccepted, &l.JobStatus, &l.PublishFailures, &l.LastPublishError)
	return l, err
}
