package dispatch

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"tomatolive/internal/config"
	"tomatolive/internal/platform"
	"tomatolive/internal/riders"
)

const (
	maxDeliveries  = 5
	enqueueLease   = 15 * time.Second
	processTimeout = 10 * time.Second
	beatEvery      = 5 * time.Second
	beatTTL        = 20 * time.Second
)

// Worker runs the background side of the system: a fixed pool of dispatch
// consumers plus four small loops. Any number of workers may run at once.
type Worker struct {
	db     *pgxpool.Pool
	rdb    *redis.Client
	engine *Engine
	queue  *Queue
	locs   *riders.LocationStore
	cfg    config.Config
	log    *slog.Logger
	name   string
	errors atomic.Int64
}

func NewWorker(db *pgxpool.Pool, rdb *redis.Client, e *Engine, q *Queue, l *riders.LocationStore, cfg config.Config, log *slog.Logger) *Worker {
	host, _ := os.Hostname()
	return &Worker{db: db, rdb: rdb, engine: e, queue: q, locs: l, cfg: cfg, log: log,
		name: fmt.Sprintf("%s-%s", host, uuid.NewString()[:8])}
}

// Run blocks until ctx is cancelled and in-flight messages have finished.
func (w *Worker) Run(ctx context.Context) error {
	if err := w.queue.ensureGroup(ctx); err != nil {
		return err
	}
	var wg sync.WaitGroup
	_ = w.beat(ctx)
	for i := range w.cfg.DispatchWorkers {
		wg.Go(func() { w.consume(ctx, fmt.Sprintf("%s-%d", w.name, i)) })
	}
	wg.Go(func() { w.every(ctx, w.cfg.SchedulerTick, "scheduler", w.schedule) })
	wg.Go(func() { w.every(ctx, beatEvery, "heartbeat", w.beat) })
	wg.Go(func() { w.every(ctx, w.cfg.ReclaimIdle/3, "reclaimer", w.reclaim) })
	wg.Go(func() { w.every(ctx, 15*time.Second, "janitor", w.janitor) })
	wg.Go(func() { w.every(ctx, 5*time.Second, "history", w.persistHistory) })
	w.log.Info("worker started", "consumer", w.name, "concurrency", w.cfg.DispatchWorkers)
	wg.Wait()
	// Leave no idle consumer names behind in the group. Safe because all
	// messages of a cleanly stopped consumer are acked or will be re-created
	// from dispatch_jobs by the scheduler.
	for i := range w.cfg.DispatchWorkers {
		w.rdb.XGroupDelConsumer(context.WithoutCancel(ctx), w.queue.stream, group, fmt.Sprintf("%s-%d", w.name, i))
	}
	return nil
}

func (w *Worker) every(ctx context.Context, d time.Duration, name string, f func(context.Context) error) {
	t := time.NewTicker(d)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := f(ctx); err != nil && ctx.Err() == nil {
				w.log.Error("background loop failed", "loop", name, "err", err)
			}
		}
	}
}

func (w *Worker) consume(ctx context.Context, consumer string) {
	for ctx.Err() == nil {
		msgs, err := w.queue.read(ctx, consumer)
		if err != nil {
			if ctx.Err() == nil {
				w.log.Error("queue read failed", "err", err)
				time.Sleep(time.Second)
			}
			continue
		}
		for _, m := range msgs {
			w.handle(ctx, m)
		}
	}
}

// handle acknowledges only after Process has committed. On error or crash the
// message stays pending and reclaim() picks it up.
func (w *Worker) handle(ctx context.Context, m redis.XMessage) {
	// Shutdown must not abort a half-finished dispatch.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), processTimeout)
	defer cancel()
	raw, _ := m.Values["order_id"].(string)
	id, err := uuid.Parse(raw)
	if err != nil {
		w.bury(ctx, m, "malformed order id")
		return
	}
	start := time.Now()
	out, err := w.engine.Process(ctx, id)
	platform.DispatchDuration.Observe(time.Since(start).Seconds())
	if err != nil {
		w.errors.Add(1)
		platform.DispatchOutcomes.WithLabelValues("error").Inc()
		w.log.Error("dispatch failed; will retry", "order_id", id, "err", err)
		return
	}
	platform.DispatchOutcomes.WithLabelValues(string(out)).Inc()
	w.log.Info("dispatch", "order_id", id, "outcome", out, "ms", time.Since(start).Milliseconds())
	if err := w.queue.ack(ctx, m.ID); err != nil {
		w.log.Warn("ack failed; message will be redelivered", "err", err)
	}
}

func (w *Worker) bury(ctx context.Context, m redis.XMessage, reason string) {
	platform.DeadLetters.Inc()
	w.log.Error("message dead-lettered", "message_id", m.ID, "order_id", m.Values["order_id"], "reason", reason)
	if err := w.queue.deadLetter(ctx, m, reason); err != nil {
		w.log.Error("dead-letter write failed", "err", err)
	}
}

func (w *Worker) reclaim(ctx context.Context) error {
	live, poison, err := w.queue.reclaim(ctx, w.name+"-0", w.cfg.ReclaimIdle, maxDeliveries)
	for _, m := range live {
		w.log.Warn("reclaimed message from dead consumer", "message_id", m.ID)
		w.handle(ctx, m)
	}
	for _, m := range poison {
		w.bury(ctx, m, "too many deliveries")
		if id, ok := m.Values["order_id"].(string); ok {
			_, e := w.db.Exec(ctx, `UPDATE dispatch_jobs SET status = 'FAILED', last_error = 'dead-lettered', updated_at = now()
				WHERE order_id::text = $1 AND status <> 'DONE'`, id)
			if err == nil {
				err = e
			}
		}
	}
	return err
}

// schedule turns due jobs into stream messages. This one indexed query drives
// offer expiry, retries, and recovery of enqueues lost to a Redis outage.
// Pushing next_attempt_at forward is a lease: if the message is lost, the job
// becomes due again. SKIP LOCKED lets several workers share the load.
func (w *Worker) schedule(ctx context.Context) error {
	rows, err := w.db.Query(ctx, `UPDATE dispatch_jobs SET next_attempt_at = now() + $1::interval
		WHERE order_id IN (SELECT order_id FROM dispatch_jobs
			WHERE status IN ('QUEUED','OFFERED','WAITING') AND next_attempt_at <= now()
			ORDER BY next_attempt_at LIMIT 200 FOR UPDATE SKIP LOCKED)
		RETURNING order_id`, enqueueLease)
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return err
	}
	for _, id := range ids {
		if err := w.queue.Enqueue(ctx, id); err != nil {
			return err
		}
	}
	return nil
}

// beat proves that this worker's loops are running. It first runs the
// scheduler's own database round trip, so a worker that is alive but cannot
// reach PostgreSQL does not look healthy.
func (w *Worker) beat(ctx context.Context) error {
	if err := w.db.Ping(ctx); err != nil {
		return err
	}
	return w.rdb.Set(ctx, w.cfg.RedisPrefix+"worker:"+w.name, w.errors.Load(), beatTTL).Err()
}

// Health is what operators and the simulator can see of the worker side.
type Health struct {
	Workers        int   `json:"workers"`
	DispatchErrors int64 `json:"dispatch_errors"` // since the live workers started
	Backlog        int   `json:"jobs_overdue"`    // due for over five seconds and not picked up
	Unacked        int64 `json:"messages_unacked"`
	DeadLetters    int64 `json:"dead_letters"`
}

// ReadHealth collects Health from any process.
func ReadHealth(ctx context.Context, db *pgxpool.Pool, rdb *redis.Client, q *Queue, prefix string) (h Health, err error) {
	var keys []string
	it := rdb.Scan(ctx, 0, prefix+"worker:*", 500).Iterator()
	for it.Next(ctx) {
		keys = append(keys, it.Val())
	}
	if err = it.Err(); err != nil {
		return h, err
	}
	for _, k := range keys {
		n, err := rdb.Get(ctx, k).Int64()
		if err == redis.Nil {
			continue // expired between the two commands
		}
		if err != nil {
			return h, err
		}
		h.Workers++
		h.DispatchErrors += n
	}
	if h.Unacked, h.DeadLetters, err = q.Stats(ctx); err != nil {
		return h, err
	}
	err = db.QueryRow(ctx, `SELECT count(*)::int FROM dispatch_jobs WHERE status IN ('QUEUED','OFFERED','WAITING')
		AND next_attempt_at < now() - interval '5 seconds'`).Scan(&h.Backlog)
	return h, err
}

func (w *Worker) janitor(ctx context.Context) error {
	if _, err := w.locs.PruneOffline(ctx); err != nil {
		return err
	}
	_, err := w.db.Exec(ctx, `DELETE FROM rider_locations WHERE ctid IN
		(SELECT ctid FROM rider_locations WHERE recorded_at < now() - interval '7 days' LIMIT 5000)`)
	return err
}

// persistHistory batch-writes sampled positions: many pings, one INSERT.
func (w *Worker) persistHistory(ctx context.Context) error {
	stream := w.cfg.RedisPrefix + riders.HistoryStream
	msgs, err := w.rdb.XRangeN(ctx, stream, "-", "+", 1000).Result()
	if err != nil || len(msgs) == 0 {
		return err
	}
	var ids []uuid.UUID
	var at []time.Time
	var lat, lng []float64
	done := make([]string, 0, len(msgs))
	for _, m := range msgs {
		done = append(done, m.ID)
		rid, _ := m.Values["rider"].(string)
		v, _ := m.Values["v"].(string)
		id, e1 := uuid.Parse(rid)
		loc, e2 := riders.ParseLocation(v)
		if e1 != nil || e2 != nil {
			continue
		}
		ids, at, lat, lng = append(ids, id), append(at, loc.RecordedAt), append(lat, loc.Lat), append(lng, loc.Lng)
	}
	// Insert, then delete: a crash in between only repeats an idempotent insert.
	if _, err := w.db.Exec(ctx, `INSERT INTO rider_locations (rider_id, recorded_at, lat, lng)
		SELECT * FROM unnest($1::uuid[], $2::timestamptz[], $3::float8[], $4::float8[]) AS t(r, a, la, ln)
		WHERE EXISTS (SELECT 1 FROM riders WHERE id = t.r) ON CONFLICT DO NOTHING`, ids, at, lat, lng); err != nil {
		return err
	}
	return w.rdb.XDel(ctx, stream, done...).Err()
}
