// Package payments verifies signed provider webhooks and settles orders.
package payments

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tomatolive/internal/domain"
	"tomatolive/internal/events"
)

type Service struct {
	db        *pgxpool.Pool
	notify    events.Notifier
	secret    []byte
	tolerance time.Duration
	log       *slog.Logger
}

func NewService(db *pgxpool.Pool, n events.Notifier, secret string, tolerance time.Duration, log *slog.Logger) *Service {
	return &Service{db, n, []byte(secret), tolerance, log}
}

var (
	errSignature = domain.E(401, "INVALID_SIGNATURE", "The webhook signature is missing or invalid.")
	errTimestamp = domain.E(401, "SIGNATURE_EXPIRED", "The webhook timestamp is outside the allowed tolerance.")
)

// Sign builds an X-Signature header: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<body>")>.
func Sign(secret []byte, t time.Time, body []byte) string {
	ts := strconv.FormatInt(t.Unix(), 10)
	return "t=" + ts + ",v1=" + hex.EncodeToString(mac(secret, ts, body))
}

func mac(secret []byte, ts string, body []byte) []byte {
	h := hmac.New(sha256.New, secret)
	h.Write([]byte(ts + "."))
	h.Write(body)
	return h.Sum(nil)
}

// Verify authenticates the exact raw bytes. The MAC is checked before the
// timestamp so an unauthenticated caller learns nothing about our clock.
func (s *Service) Verify(header string, body []byte, now time.Time) error {
	var ts string
	var sigs [][]byte
	for part := range strings.SplitSeq(header, ",") {
		k, v, _ := strings.Cut(strings.TrimSpace(part), "=")
		switch k {
		case "t":
			ts = v
		case "v1": // several are allowed so the provider can rotate secrets
			if b, err := hex.DecodeString(v); err == nil {
				sigs = append(sigs, b)
			}
		}
	}
	unix, err := strconv.ParseInt(ts, 10, 64)
	if err != nil {
		return errSignature
	}
	want, ok := mac(s.secret, ts, body), false
	for _, sig := range sigs {
		ok = hmac.Equal(sig, want) || ok // constant-time comparison
	}
	if !ok {
		return errSignature
	}
	if d := now.Sub(time.Unix(unix, 0)); d > s.tolerance || d < -s.tolerance {
		return errTimestamp
	}
	return nil
}

type Event struct {
	ID   string `json:"id"`
	Type string `json:"type"`
	Data struct {
		OrderID  string       `json:"order_id"`
		Amount   domain.Money `json:"amount"`
		Currency string       `json:"currency"` // optional; INR when omitted
	} `json:"data"`
}

type Result struct {
	Received  bool   `json:"received"`
	Outcome   string `json:"outcome"`
	Duplicate bool   `json:"duplicate"`
}

// Handle verifies and applies one webhook. The event-id insert and the order
// update share a transaction: a crash leaves neither, a replay finds both.
func (s *Service) Handle(ctx context.Context, header string, body []byte) (Result, error) {
	if err := s.Verify(header, body, time.Now()); err != nil {
		return Result{}, err
	}
	var ev Event
	if err := json.Unmarshal(body, &ev); err != nil {
		return Result{}, domain.E(400, "INVALID_JSON", "The webhook body is not valid: "+err.Error())
	}
	if ev.ID == "" || len(ev.ID) > 200 || ev.Type == "" {
		return Result{}, domain.Invalid("id and type are required.")
	}
	res := Result{Received: true, Outcome: "ignored"}
	var orderID *uuid.UUID
	if ev.Type == "payment.succeeded" || ev.Type == "payment.failed" {
		id, err := uuid.Parse(ev.Data.OrderID)
		if err != nil {
			return Result{}, domain.ErrOrderNotFound
		}
		orderID = &id
	}
	sum := sha256.Sum256(body)
	hash := hex.EncodeToString(sum[:])

	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		var status domain.Status
		var payStatus, currency string
		var total domain.Money
		if orderID != nil {
			err := tx.QueryRow(ctx, `SELECT status, payment_status, total_paise, currency FROM orders WHERE id = $1 FOR UPDATE`,
				*orderID).Scan(&status, &payStatus, &total, &currency)
			if errors.Is(err, pgx.ErrNoRows) {
				return domain.ErrOrderNotFound
			}
			if err != nil {
				return err
			}
		}
		tag, err := tx.Exec(ctx, `INSERT INTO payment_events (event_id, type, order_id, body_sha256, outcome)
			VALUES ($1,$2,$3,$4,'') ON CONFLICT DO NOTHING`, ev.ID, ev.Type, orderID, hash)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			var prev string
			if err := tx.QueryRow(ctx, `SELECT body_sha256, outcome FROM payment_events WHERE event_id = $1`,
				ev.ID).Scan(&prev, &res.Outcome); err != nil {
				return err
			}
			if prev != hash {
				return domain.E(409, "EVENT_ID_REUSED", "This event id was already used with different content.")
			}
			res.Duplicate = true
			return nil
		}
		switch ev.Type {
		case "payment.failed":
			res.Outcome = "payment_failed" // the order stays unpaid and may be retried
		case "payment.succeeded":
			if ev.Data.Currency != "" && !strings.EqualFold(ev.Data.Currency, currency) {
				return domain.E(422, "CURRENCY_MISMATCH", "The payment currency does not match the order.")
			}
			if ev.Data.Amount != total {
				return domain.E(422, "AMOUNT_MISMATCH", "The payment amount does not match the order total.")
			}
			if res.Outcome, err = s.settle(ctx, tx, *orderID, ev, status, payStatus, currency); err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx, `UPDATE payment_events SET outcome = $2 WHERE event_id = $1`, ev.ID, res.Outcome)
		return err
	})
	if err != nil {
		if e, ok := domain.As(err); ok {
			// Rolled back, so the event id stays free for a corrected delivery.
			s.log.Warn("webhook rejected", "event_id", ev.ID, "code", e.Code)
		}
		return Result{}, err
	}
	if orderID != nil && !res.Duplicate {
		s.notify.Notify(ctx, events.OrderTopic(*orderID))
	}
	return res, nil
}

func (s *Service) settle(ctx context.Context, tx pgx.Tx, id uuid.UUID, ev Event, status domain.Status, payStatus, currency string) (string, error) {
	if payStatus != "PENDING" {
		return "already_paid", nil // a second charge for the same order needs a manual refund
	}
	outcome, newStatus := "paid", "PAID"
	if status == domain.Cancelled {
		outcome, newStatus = "refund_pending", "REFUND_PENDING"
	}
	if _, err := tx.Exec(ctx, `INSERT INTO payments (id, order_id, event_id, amount_paise, currency) VALUES ($1,$2,$3,$4,$5)`,
		uuid.New(), id, ev.ID, int64(ev.Data.Amount), currency); err != nil {
		return "", err
	}
	if _, err := tx.Exec(ctx, `UPDATE orders SET payment_status = $2, paid_at = now() WHERE id = $1`, id, newStatus); err != nil {
		return "", err
	}
	return outcome, events.Append(ctx, tx, id, events.PaymentVerified, map[string]any{"payment_status": newStatus})
}

// MockPay plays the role of the provider in local development: it signs a real
// webhook body and feeds it through the same verification path.
func (s *Service) MockPay(ctx context.Context, customer, orderID uuid.UUID) (Result, error) {
	var total domain.Money
	err := s.db.QueryRow(ctx, `SELECT total_paise FROM orders WHERE id = $1 AND customer_id = $2`, orderID, customer).Scan(&total)
	if errors.Is(err, pgx.ErrNoRows) {
		return Result{}, domain.ErrOrderNotFound
	}
	if err != nil {
		return Result{}, err
	}
	body := fmt.Appendf(nil, `{"id":"mock_%s","type":"payment.succeeded","data":{"order_id":"%s","amount":%s}}`, uuid.New(), orderID, total)
	return s.Handle(ctx, Sign(s.secret, time.Now(), body), body)
}
