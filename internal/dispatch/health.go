package dispatch

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"

	"tomatolive/internal/riders"
)

// Health is what operators and the simulator can see of the worker side. It is
// read from the shared stores, so any API process can report it.
type Health struct {
	Status          string     `json:"status"` // ok, degraded (work is overdue) or down (no worker)
	Workers         int        `json:"workers"`
	LastProcessedAt *time.Time `json:"last_processed_at"` // to within the 5 s heartbeat
	DispatchErrors  int64      `json:"dispatch_errors"`   // since the live workers started
	Pending         int        `json:"jobs_pending"`      // orders waiting for a rider or for an answer
	Backlog         int        `json:"jobs_overdue"`      // due for over five seconds and not picked up
	Unpublished     int        `json:"jobs_unpublished"`  // last attempt to publish to Redis failed
	Waiting         int64      `json:"messages_waiting"`  // published, not yet read by a worker
	Unacked         int64      `json:"messages_unacked"`
	DeadLetters     int64      `json:"dead_letters"`
}

// ReadHealth collects Health. An error means a store is unreachable.
func ReadHealth(ctx context.Context, db *pgxpool.Pool, rdb *redis.Client, q *Queue, prefix string) (h Health, err error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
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
		if errors.Is(err, redis.Nil) {
			continue // expired between the two commands
		}
		if err != nil {
			return h, err
		}
		h.Workers++
		h.DispatchErrors += n
	}
	last, err := rdb.ZScore(ctx, prefix+"processed", "last").Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return h, err
	}
	if last > 0 {
		t := time.UnixMilli(int64(last)).UTC()
		h.LastProcessedAt = &t
	}
	if h.Unacked, h.DeadLetters, err = q.Stats(ctx); err != nil {
		return h, err
	}
	if h.Waiting, err = q.Waiting(ctx); err != nil {
		return h, err
	}
	if err = db.QueryRow(ctx, `SELECT count(*)::int, (count(*) FILTER (WHERE next_attempt_at < now() - interval '5 seconds'))::int,
			(count(*) FILTER (WHERE publish_failures > 0))::int
		FROM dispatch_jobs WHERE status IN ('QUEUED','OFFERED','WAITING')`).Scan(&h.Pending, &h.Backlog, &h.Unpublished); err != nil {
		return h, err
	}
	switch {
	case h.Workers == 0:
		h.Status = "down"
	case h.Backlog > 0:
		h.Status = "degraded"
	default:
		h.Status = "ok"
	}
	return h, nil
}

// Collector exports the shared state as Prometheus gauges. Results are cached
// for a few seconds, so scraping often costs the stores nothing extra.
type Collector struct {
	db     *pgxpool.Pool
	locs   *riders.LocationStore
	health func(context.Context) (Health, error)
	log    *slog.Logger

	mu    sync.Mutex
	until time.Time
	last  []prometheus.Metric
}

func NewCollector(db *pgxpool.Pool, locs *riders.LocationStore, health func(context.Context) (Health, error), log *slog.Logger) *Collector {
	return &Collector{db: db, locs: locs, health: health, log: log}
}

func desc(name, help string, labels ...string) *prometheus.Desc {
	return prometheus.NewDesc(name, help, labels, nil)
}

var (
	upDesc          = desc("dispatch_state_up", "1 if PostgreSQL and Redis answered; the other dispatch_* gauges are missing otherwise.")
	workersDesc     = desc("dispatch_workers", "Workers with a live heartbeat.")
	lastDesc        = desc("dispatch_last_processed_timestamp_seconds", "When a worker last processed a message.")
	jobsDesc        = desc("dispatch_jobs", "Unfinished dispatch jobs: pending (all), overdue, unpublished.", "state")
	messagesDesc    = desc("dispatch_messages", "Redis Stream messages: waiting, unacked, dead_letter.", "state")
	ridersDesc      = desc("riders", "Active riders by presence: online (pinged in the last 60 s) or offline.", "presence")
	recentOfferDesc = desc("dispatch_offers_recent", "Offers created in the last 15 minutes, by current status.", "status")
)

func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{upDesc, workersDesc, lastDesc, jobsDesc, messagesDesc, ridersDesc, recentOfferDesc} {
		ch <- d
	}
}

func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if time.Now().After(c.until) {
		m, err := c.read()
		up := 1.0
		if err != nil {
			c.log.Warn("dispatch metrics unavailable", "err", err)
			m, up = nil, 0
		}
		c.last = append(m, prometheus.MustNewConstMetric(upDesc, prometheus.GaugeValue, up))
		c.until = time.Now().Add(5 * time.Second)
	}
	for _, m := range c.last {
		ch <- m
	}
}

func (c *Collector) read() (out []prometheus.Metric, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	add := func(d *prometheus.Desc, v float64, labels ...string) {
		out = append(out, prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, labels...))
	}
	h, err := c.health(ctx)
	if err != nil {
		return nil, err
	}
	add(workersDesc, float64(h.Workers))
	if h.LastProcessedAt != nil {
		add(lastDesc, float64(h.LastProcessedAt.UnixMilli())/1000)
	}
	add(jobsDesc, float64(h.Pending), "pending")
	add(jobsDesc, float64(h.Backlog), "overdue")
	add(jobsDesc, float64(h.Unpublished), "unpublished")
	add(messagesDesc, float64(h.Waiting), "waiting")
	add(messagesDesc, float64(h.Unacked), "unacked")
	add(messagesDesc, float64(h.DeadLetters), "dead_letter")

	online, err := c.locs.OnlineCount(ctx)
	if err != nil {
		return nil, err
	}
	var active int64
	if err = c.db.QueryRow(ctx, `SELECT count(*) FROM riders WHERE is_active`).Scan(&active); err != nil {
		return nil, err
	}
	add(ridersDesc, float64(online), "online")
	add(ridersDesc, float64(max(active-online, 0)), "offline")

	recent := map[string]int{"PENDING": 0, "ACCEPTED": 0, "REJECTED": 0, "EXPIRED": 0, "CANCELLED": 0}
	rows, err := c.db.Query(ctx, `SELECT status, count(*)::int FROM rider_offers WHERE created_at > now() - interval '15 minutes' GROUP BY 1`)
	if err != nil {
		return nil, err
	}
	var status string
	var n int
	if _, err = pgx.ForEachRow(rows, []any{&status, &n}, func() error { recent[status] = n; return nil }); err != nil {
		return nil, err
	}
	for s, n := range recent {
		add(recentOfferDesc, float64(n), s)
	}
	return out, nil
}
