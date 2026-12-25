// Package config loads all runtime settings from environment variables.
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"
)

type Config struct {
	Env          string
	Port         string
	WorkerPort   string
	DatabaseURL  string
	RedisURL     string
	RedisPrefix  string
	DBMaxConns   int
	JWTSecret    string
	JWTTTL       time.Duration
	EvalHooks    bool
	MockPayments bool
	ClientIPHdr  string // header set by a trusted proxy; empty means use the socket address

	AdminEmail    string
	AdminPassword string

	WebhookSecret    string
	WebhookTolerance time.Duration

	HeartbeatTTL    time.Duration
	SilentAfter     time.Duration // riders quiet for longer are offered orders only as a last resort
	OfferTTL        time.Duration
	RiderCooldown   time.Duration // how long an expired offer excludes the same rider from the same order
	DispatchWorkers int
	RedisPoolSize   int // connections per process; one more is used for live tracking
	SchedulerTick   time.Duration
	RadiusKM        float64
	MaxRadiusKM     float64
	MaxAttempts     int
	ReclaimIdle     time.Duration // un-acked stream messages older than this are taken over
	Strategy        string        // nearest | scored
	BatchingEnabled bool
	Weights         Weights
	AvgSpeedKMH     float64

	LLMProvider string // none | anthropic | openai
	LLMKey      string
	LLMModel    string
	LLMBaseURL  string
	LLMTimeout  time.Duration

	RatePerSecond float64
	RateBurst     int
}

// Weights configure the dispatch score (lower score wins).
type Weights struct {
	Distance, ETA, Workload, Freshness, Acceptance, BatchBonus float64
}

func Load() (Config, error) {
	p := &parser{}
	c := Config{
		Env:          p.str("APP_ENV", "development"),
		Port:         p.str("PORT", "8080"),
		WorkerPort:   p.str("WORKER_PORT", "9090"),
		DatabaseURL:  p.str("DATABASE_URL", ""),
		RedisURL:     p.str("REDIS_URL", ""),
		RedisPrefix:  p.str("REDIS_PREFIX", "tl:"),
		DBMaxConns:   p.int("DB_MAX_CONNS", 20),
		JWTSecret:    p.str("JWT_SECRET", ""),
		JWTTTL:       p.dur("JWT_TTL", 24*time.Hour),
		EvalHooks:    p.bool("ENABLE_EVAL_HOOKS", false),
		MockPayments: p.bool("ENABLE_MOCK_PAYMENTS", false),
		ClientIPHdr:  p.str("CLIENT_IP_HEADER", ""),

		AdminEmail:    p.str("ADMIN_EMAIL", ""),
		AdminPassword: p.str("ADMIN_PASSWORD", ""),

		WebhookSecret:    p.str("PAYMENT_WEBHOOK_SECRET", ""),
		WebhookTolerance: p.dur("PAYMENT_WEBHOOK_TOLERANCE", 5*time.Minute),

		HeartbeatTTL:    p.dur("RIDER_HEARTBEAT_TTL", 60*time.Second),
		SilentAfter:     p.dur("RIDER_SILENT_AFTER", 15*time.Second),
		OfferTTL:        p.dur("OFFER_TTL", 30*time.Second),
		RiderCooldown:   p.dur("DISPATCH_RIDER_COOLDOWN", 2*time.Minute),
		DispatchWorkers: p.int("DISPATCH_WORKERS", 8),
		RedisPoolSize:   p.int("REDIS_POOL_SIZE", 10),
		SchedulerTick:   p.dur("DISPATCH_SCHEDULER_TICK", 500*time.Millisecond),
		RadiusKM:        p.float("DISPATCH_RADIUS_KM", 5),
		MaxRadiusKM:     p.float("DISPATCH_MAX_RADIUS_KM", 15),
		MaxAttempts:     p.int("DISPATCH_MAX_ATTEMPTS", 200),
		ReclaimIdle:     p.dur("DISPATCH_RECLAIM_IDLE", 15*time.Second),
		Strategy:        p.str("DISPATCH_STRATEGY", "nearest"),
		BatchingEnabled: p.bool("DISPATCH_BATCHING", true),
		Weights: Weights{
			Distance:   p.float("SCORE_WEIGHT_DISTANCE", 0.80),
			ETA:        p.float("SCORE_WEIGHT_ETA", 0.10),
			Workload:   p.float("SCORE_WEIGHT_WORKLOAD", 0.04),
			Freshness:  p.float("SCORE_WEIGHT_FRESHNESS", 0.02),
			Acceptance: p.float("SCORE_WEIGHT_ACCEPTANCE", 0.02),
			BatchBonus: p.float("SCORE_BATCH_BONUS", 0.10),
		},
		AvgSpeedKMH: p.float("AVG_SPEED_KMH", 20),

		LLMProvider: p.str("LLM_PROVIDER", "none"),
		LLMKey:      p.str("LLM_API_KEY", ""),
		LLMModel:    p.str("LLM_MODEL", ""),
		LLMBaseURL:  p.str("LLM_BASE_URL", ""),
		LLMTimeout:  p.dur("LLM_TIMEOUT", 20*time.Second),

		RatePerSecond: p.float("RATE_LIMIT_RPS", 50),
		RateBurst:     p.int("RATE_LIMIT_BURST", 200),
	}
	return c, errors.Join(append(p.errs, c.validate())...)
}

func (c Config) validate() error {
	var errs []error
	req := func(name, v string) {
		if v == "" {
			errs = append(errs, fmt.Errorf("%s is required", name))
		}
	}
	req("DATABASE_URL", c.DatabaseURL)
	req("REDIS_URL", c.RedisURL)
	req("PAYMENT_WEBHOOK_SECRET", c.WebhookSecret)
	if len(c.JWTSecret) < 32 {
		errs = append(errs, errors.New("JWT_SECRET must be at least 32 characters"))
	}
	if c.OfferTTL <= 0 || c.HeartbeatTTL <= 0 || c.AvgSpeedKMH <= 0 || c.DispatchWorkers < 1 || c.RedisPoolSize < 1 ||
		c.RadiusKM <= 0 || c.MaxRadiusKM < c.RadiusKM || c.SchedulerTick <= 0 || c.DBMaxConns < 2 {
		errs = append(errs, errors.New("durations, speed, radii, worker and connection counts must be positive"))
	}
	if c.Strategy != "nearest" && c.Strategy != "scored" {
		errs = append(errs, errors.New("DISPATCH_STRATEGY must be nearest or scored"))
	}
	return errors.Join(errs...)
}

type parser struct{ errs []error }

func (p *parser) str(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func parse[T any](p *parser, k string, def T, f func(string) (T, error)) T {
	v := os.Getenv(k)
	if v == "" {
		return def
	}
	out, err := f(v)
	if err != nil {
		p.errs = append(p.errs, fmt.Errorf("%s: %w", k, err))
		return def
	}
	return out
}

func (p *parser) int(k string, d int) int    { return parse(p, k, d, strconv.Atoi) }
func (p *parser) bool(k string, d bool) bool { return parse(p, k, d, strconv.ParseBool) }
func (p *parser) dur(k string, d time.Duration) time.Duration {
	return parse(p, k, d, time.ParseDuration)
}
func (p *parser) float(k string, d float64) float64 {
	return parse(p, k, d, func(s string) (float64, error) { return strconv.ParseFloat(s, 64) })
}
