package dispatch

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// Queue is the Redis Stream that carries dispatch wake-ups. Delivery is
// at-least-once; duplicates are harmless because Engine.Process is idempotent.
type Queue struct {
	rdb    *redis.Client
	stream string
}

const (
	group  = "dispatchers"
	maxLen = 100_000
)

func NewQueue(rdb *redis.Client, prefix string) *Queue {
	return &Queue{rdb, prefix + "stream:dispatch"}
}

func (q *Queue) deadStream() string { return q.stream + ":dead" }

func (q *Queue) Enqueue(ctx context.Context, orderID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	return q.rdb.XAdd(ctx, &redis.XAddArgs{Stream: q.stream, MaxLen: maxLen, Approx: true,
		Values: []any{"order_id", orderID.String()}}).Err()
}

func (q *Queue) ensureGroup(ctx context.Context) error {
	err := q.rdb.XGroupCreateMkStream(ctx, q.stream, group, "0").Err()
	if err != nil && strings.Contains(err.Error(), "BUSYGROUP") {
		return nil
	}
	return err
}

// read blocks for up to two seconds for new messages.
func (q *Queue) read(ctx context.Context, consumer string) ([]redis.XMessage, error) {
	res, err := q.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{Group: group, Consumer: consumer,
		Streams: []string{q.stream, ">"}, Count: 1, Block: 2 * time.Second}).Result()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		if strings.Contains(err.Error(), "NOGROUP") { // Redis was flushed or replaced
			return nil, q.ensureGroup(ctx)
		}
		return nil, err
	}
	return res[0].Messages, nil
}

// ack is called only after the work has committed.
func (q *Queue) ack(ctx context.Context, id string) error {
	return q.rdb.XAck(ctx, q.stream, group, id).Err()
}

// reclaim takes over messages whose consumer died before acknowledging.
// Messages delivered more than maxDeliveries times are returned as poison.
func (q *Queue) reclaim(ctx context.Context, consumer string, idle time.Duration, maxDeliveries int64) (live, poison []redis.XMessage, err error) {
	pend, err := q.rdb.XPendingExt(ctx, &redis.XPendingExtArgs{Stream: q.stream, Group: group,
		Idle: idle, Start: "-", End: "+", Count: 50}).Result()
	if err != nil || len(pend) == 0 {
		return nil, nil, err
	}
	ids := make([]string, len(pend))
	tooMany := map[string]bool{}
	for i, p := range pend {
		ids[i] = p.ID
		tooMany[p.ID] = p.RetryCount >= maxDeliveries
	}
	// XCLAIM re-checks MinIdle atomically, so only one reclaimer wins each message.
	msgs, err := q.rdb.XClaim(ctx, &redis.XClaimArgs{Stream: q.stream, Group: group, Consumer: consumer,
		MinIdle: idle, Messages: ids}).Result()
	for _, m := range msgs {
		if tooMany[m.ID] {
			poison = append(poison, m)
		} else {
			live = append(live, m)
		}
	}
	return live, poison, err
}

func (q *Queue) deadLetter(ctx context.Context, m redis.XMessage, reason string) error {
	if err := q.rdb.XAdd(ctx, &redis.XAddArgs{Stream: q.deadStream(), MaxLen: 10_000, Approx: true,
		Values: []any{"order_id", m.Values["order_id"], "message_id", m.ID, "reason", reason}}).Err(); err != nil {
		return err
	}
	return q.ack(ctx, m.ID)
}

// Waiting is the number of messages no consumer has read yet.
func (q *Queue) Waiting(ctx context.Context) (int64, error) {
	groups, err := q.rdb.XInfoGroups(ctx, q.stream).Result()
	if err != nil {
		if strings.Contains(err.Error(), "no such key") {
			return 0, nil
		}
		return 0, err
	}
	for _, g := range groups {
		if g.Name == group {
			return max(g.Lag, 0), nil
		}
	}
	return 0, nil
}

// Stats reports queue depth for operators.
func (q *Queue) Stats(ctx context.Context) (pending, dead int64, err error) {
	p, err := q.rdb.XPending(ctx, q.stream, group).Result()
	if err != nil {
		if strings.Contains(err.Error(), "NOGROUP") {
			return 0, 0, nil
		}
		return 0, 0, err
	}
	dead, err = q.rdb.XLen(ctx, q.deadStream()).Result()
	return p.Count, dead, err
}
