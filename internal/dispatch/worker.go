package dispatch

import (
	"context"
	"errors"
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
	lastOK atomic.Int64 // unix ms of the last message processed without error
	beatAt atomic.Int64 // unix ms of the last heartbeat that reached both stores
}

func NewWorker(db *pgxpool.Pool, rdb *redis.Client, e *Engine, q *Queue, l *riders.LocationStore, cfg config.Config, log *slog.Logger) *Worker {
	host, _ := os.Hostname()
	return &Worker{db: db, rdb: rdb, engine: e, queue: q, locs: l, cfg: cfg, log: log,
		name: fmt.Sprintf("%s-%s", host, uuid.NewString()[:8])}
}

// Run blocks until ctx is cancelled and in-flight messages have finished.
func (w *Worker) Run(ctx context.Context) error {
	if err := w.queue.ensureGroup(ctx); err != nil {
		// Not fatal: read() creates the group once Redis is back.
		w.log.Warn("starting without Redis", "err", err)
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
func (w *Worker) handle(ctx context.Context, m redis.XMessage) (done bool) {
	// Shutdown must not abort a half-finished dispatch.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), processTimeout)
	defer cancel()
	raw, _ := m.Values["order_id"].(string)
	id, err := uuid.Parse(raw)
	if err != nil {
		w.bury(ctx, m, "malformed order id")
		return true
	}
	start := time.Now()
	out, err := w.engine.Process(ctx, id)
	platform.DispatchDuration.Observe(time.Since(start).Seconds())
	if err != nil {
		w.errors.Add(1)
		platform.DispatchOutcomes.WithLabelValues("error").Inc()
		w.log.Error("dispatch failed; will retry", "order_id", id, "err", err)
		return false
	}
	w.lastOK.Store(time.Now().UnixMilli())
	if out == Outstanding || out == NotNeeded {
		platform.DuplicateDeliveries.WithLabelValues("nothing_to_do").Inc()
	}
	platform.DispatchOutcomes.WithLabelValues(string(out)).Inc()
	w.log.Info("dispatch", "order_id", id, "outcome", out, "ms", time.Since(start).Milliseconds())
	if err := w.queue.ack(ctx, m.ID); err != nil {
		w.log.Warn("ack failed; message will be redelivered", "err", err)
	}
	return true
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
		platform.DuplicateDeliveries.WithLabelValues("redelivered").Inc()
		w.handle(ctx, m)
	}
	for _, m := range poison {
		// One last try. Earlier failures may have been an outage that is over by
		// now, and a healthy order must not be given up because of that.
		platform.DuplicateDeliveries.WithLabelValues("redelivered").Inc()
		if w.handle(ctx, m) {
			continue
		}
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

// schedule is the outbox publisher: it turns due jobs, which were committed
// together with the order, into stream messages. This one indexed query drives
// offer expiry, retries, and recovery of messages lost to a crash or a Redis
// outage. Pushing next_attempt_at forward is a lease: if this process dies
// before publishing, the job becomes due again. SKIP LOCKED lets several
// publishers share the load without publishing the same job twice.
func (w *Worker) schedule(ctx context.Context) error {
	rows, err := w.db.Query(ctx, `UPDATE dispatch_jobs SET next_attempt_at = now() + $1::interval
		WHERE order_id IN (SELECT order_id FROM dispatch_jobs
			WHERE status IN ('QUEUED','OFFERED','WAITING') AND next_attempt_at <= now()
			ORDER BY next_attempt_at LIMIT 200 FOR UPDATE SKIP LOCKED)
		RETURNING order_id, publish_failures > 0`, enqueueLease)
	if err != nil {
		return err
	}
	var ids, recovered []uuid.UUID
	var id uuid.UUID
	var failedBefore bool
	if _, err = pgx.ForEachRow(rows, []any{&id, &failedBefore}, func() error {
		ids = append(ids, id)
		if failedBefore {
			recovered = append(recovered, id)
		}
		return nil
	}); err != nil {
		return err
	}
	for i, id := range ids {
		if err := w.queue.Enqueue(ctx, id); err != nil {
			// Redis is unreachable, so the rest would fail too. Give the leases
			// back early: retry after 0.5, 1, 2, 4, then every 5 s, with jitter.
			rest := ids[i:]
			platform.PublishFailures.Add(float64(len(rest)))
			// This must also work while shutting down, when ctx is already cancelled.
			back, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer cancel()
			_, dbErr := w.db.Exec(back, `UPDATE dispatch_jobs SET publish_failures = publish_failures + 1, last_error = $2,
				next_attempt_at = now() + make_interval(secs => LEAST(0.5 * power(2, LEAST(publish_failures, 10)), 5) * (0.8 + 0.4 * random()))
				WHERE order_id = ANY($1) AND status IN ('QUEUED','OFFERED','WAITING')`, rest, "publish: "+err.Error())
			return errors.Join(err, dbErr)
		}
	}
	if len(recovered) > 0 {
		_, err = w.db.Exec(ctx, `UPDATE dispatch_jobs SET publish_failures = 0, last_error = NULL
			WHERE order_id = ANY($1) AND status <> 'FAILED'`, recovered)
	}
	return err
}

// beat proves that this worker's loops are running. It first runs the
// scheduler's own database round trip, so a worker that is alive but cannot
// reach PostgreSQL does not look healthy.
func (w *Worker) beat(ctx context.Context) error {
	if err := w.db.Ping(ctx); err != nil {
		return err
	}
	now := time.Now().UnixMilli()
	_, err := w.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		p.Set(ctx, w.cfg.RedisPrefix+"worker:"+w.name, w.errors.Load(), beatTTL)
		if ok := w.lastOK.Load(); ok > 0 { // several workers: the latest wins
			p.ZAddGT(ctx, w.cfg.RedisPrefix+"processed", redis.Z{Score: float64(ok), Member: "last"})
		}
		return nil
	})
	if err == nil {
		w.beatAt.Store(now)
	}
	return err
}

// Healthy reports whether this worker's loops are turning and both stores answer.
func (w *Worker) Healthy() bool {
	return time.Since(time.UnixMilli(w.beatAt.Load())) < beatTTL
}

func (w *Worker) janitor(ctx context.Context) error {
	if _, err := w.locs.PruneOffline(ctx); err != nil {
		return err
	}
	_, err := w.db.Exec(ctx, `DELETE FROM rider_locations WHERE ctid IN
		(SELECT ctid FROM rider_locations WHERE recorded_at < now() - interval '7 days' LIMIT 5000)`)
	if err != nil {
		return err
	}
	_, err = w.db.Exec(ctx, `DELETE FROM dispatch_attempts WHERE ctid IN
		(SELECT ctid FROM dispatch_attempts WHERE created_at < now() - interval '7 days' LIMIT 5000)`)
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
