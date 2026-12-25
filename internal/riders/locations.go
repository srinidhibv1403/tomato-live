// Package riders owns rider state: hot locations (Redis), capacity and offers (PostgreSQL).
package riders

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"tomatolive/internal/domain"
	"tomatolive/internal/events"
)

// Location is a rider's last known position.
type Location struct {
	domain.Point
	RecordedAt time.Time `json:"recorded_at"` // device time
	ReceivedAt time.Time `json:"-"`           // server time, drives freshness
}

// LocationStore keeps live positions only in Redis: one Lua round trip per
// ping and no PostgreSQL write.
//
//	geo        GEO set of all riders            (candidate search)
//	seen       ZSET rider -> last server time   (lets the janitor prune geo)
//	hb:<id>    "ts|rx|lat|lng" with a 60s TTL   (existence == rider is online)
//	sample:<id> NX key with a 30s TTL           (rate-limits history rows)
type LocationStore struct {
	rdb    *redis.Client
	prefix string
	ttl    time.Duration
}

func NewLocationStore(rdb *redis.Client, prefix string, ttl time.Duration) *LocationStore {
	return &LocationStore{rdb, prefix, ttl}
}

const (
	sampleEvery   = 30 * time.Second
	maxClockAhead = 10 * time.Second
	HistoryStream = "stream:locations"
)

// The stale check and the writes must be one atomic step: two pings arriving
// out of order on different API instances must never move a rider backwards.
var updateScript = redis.NewScript(`
local cur = redis.call('GET', KEYS[2])
if cur and tonumber(ARGV[2]) < tonumber(string.match(cur, '^(%d+)')) then return -1 end
local v = table.concat({ARGV[2], ARGV[3], ARGV[4], ARGV[5]}, '|')
redis.call('SET', KEYS[2], v, 'PX', ARGV[6])
redis.call('GEOADD', KEYS[1], ARGV[5], ARGV[4], ARGV[1])
redis.call('ZADD', KEYS[3], ARGV[3], ARGV[1])
redis.call('PUBLISH', KEYS[5], v)
if redis.call('SET', KEYS[4], '1', 'NX', 'PX', ARGV[7]) then
  redis.call('XADD', KEYS[6], 'MAXLEN', '~', '20000', '*', 'rider', ARGV[1], 'v', v)
end
return 1`)

func (s *LocationStore) args(id uuid.UUID, p domain.Point, recorded, received time.Time) ([]string, []any) {
	sid := id.String()
	return []string{s.prefix + "geo", s.prefix + "hb:" + sid, s.prefix + "seen", s.prefix + "sample:" + sid,
			s.prefix + events.LocationTopic(id), s.prefix + HistoryStream},
		[]any{sid, recorded.UnixMilli(), received.UnixMilli(), fmtF(p.Lat), fmtF(p.Lng),
			s.ttl.Milliseconds(), sampleEvery.Milliseconds()}
}

func fmtF(f float64) string { return strconv.FormatFloat(f, 'f', 7, 64) }

// Update stores a ping. A nil recordedAt means "now".
func (s *LocationStore) Update(ctx context.Context, id uuid.UUID, p domain.Point, recordedAt *time.Time) error {
	if !p.Valid() {
		return domain.Invalid("lat must be within ±85.05 and lng within ±180.")
	}
	now := time.Now()
	rec := now
	if recordedAt != nil {
		rec = *recordedAt
	}
	if rec.After(now.Add(maxClockAhead)) {
		// Accepting it would make every later honest ping look stale.
		return domain.Invalid("timestamp is in the future.")
	}
	if now.Sub(rec) > s.ttl {
		return domain.ErrStaleLocation
	}
	keys, args := s.args(id, p, rec, now)
	n, err := updateScript.Run(ctx, s.rdb, keys, args...).Int()
	if err != nil {
		return fmt.Errorf("store location: %w", err)
	}
	if n < 0 {
		return domain.ErrStaleLocation
	}
	return nil
}

// Seed bulk-loads positions for evaluation actors. Device time is backdated so
// the first real ping is never considered older than the seed.
func (s *LocationStore) Seed(ctx context.Context, pts map[uuid.UUID]domain.Point) error {
	now := time.Now()
	if err := updateScript.Load(ctx, s.rdb).Err(); err != nil {
		return err
	}
	_, err := s.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		for id, pt := range pts {
			keys, args := s.args(id, pt, now.Add(-s.ttl/2), now)
			updateScript.EvalSha(ctx, p, keys, args...)
		}
		return nil
	})
	return err
}

// Get returns the live location, or nil when the rider has gone silent.
func (s *LocationStore) Get(ctx context.Context, id uuid.UUID) (*Location, error) {
	v, err := s.rdb.Get(ctx, s.prefix+"hb:"+id.String()).Result()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return ParseLocation(v)
}

func ParseLocation(v string) (*Location, error) {
	f := strings.Split(v, "|")
	if len(f) != 4 {
		return nil, fmt.Errorf("bad location value %q", v)
	}
	ts, e1 := strconv.ParseInt(f[0], 10, 64)
	rx, e2 := strconv.ParseInt(f[1], 10, 64)
	lat, e3 := strconv.ParseFloat(f[2], 64)
	lng, e4 := strconv.ParseFloat(f[3], 64)
	if e1 != nil || e2 != nil || e3 != nil || e4 != nil {
		return nil, fmt.Errorf("bad location value %q", v)
	}
	return &Location{domain.Point{Lat: lat, Lng: lng}, time.UnixMilli(ts).UTC(), time.UnixMilli(rx).UTC()}, nil
}

type Candidate struct {
	RiderID    uuid.UUID
	DistanceKM float64
	Location   Location
}

// Nearby returns online riders around p, nearest first. These are only
// *candidates*: PostgreSQL decides who really has capacity.
func (s *LocationStore) Nearby(ctx context.Context, p domain.Point, radiusKM float64, limit int) ([]Candidate, error) {
	hits, err := s.rdb.GeoSearchLocation(ctx, s.prefix+"geo", &redis.GeoSearchLocationQuery{
		Longitude: p.Lng, Latitude: p.Lat,
		Radius: radiusKM, RadiusUnit: "km", Sort: "ASC", Count: limit,
		WithDist: true,
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("geosearch: %w", err)
	}
	if len(hits) == 0 {
		return nil, nil
	}
	keys := make([]string, len(hits))
	for i, h := range hits {
		keys[i] = s.prefix + "hb:" + h.Name
	}
	vals, err := s.rdb.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, err
	}
	out := make([]Candidate, 0, len(hits))
	for i, h := range hits {
		v, ok := vals[i].(string)
		if !ok {
			continue // heartbeat expired: offline even if still in the GEO set
		}
		id, err := uuid.Parse(h.Name)
		if err != nil {
			continue
		}
		loc, err := ParseLocation(v)
		if err != nil {
			continue
		}
		out = append(out, Candidate{id, h.Dist, *loc})
	}
	return out, nil
}

// OnlineCount is the number of riders with a live heartbeat.
func (s *LocationStore) OnlineCount(ctx context.Context) (int64, error) {
	min := strconv.FormatInt(time.Now().Add(-s.ttl).UnixMilli(), 10)
	return s.rdb.ZCount(ctx, s.prefix+"seen", min, "+inf").Result()
}

// The janitor's read and delete are one script so a rider who pings in between
// is not removed from the GEO set by mistake.
var pruneScript = redis.NewScript(`
local ids = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', '(' .. ARGV[1], 'LIMIT', 0, 500)
if #ids > 0 then
  redis.call('ZREM', KEYS[1], unpack(ids))
  redis.call('ZREM', KEYS[2], unpack(ids))
end
return #ids`)

// PruneOffline removes silent riders from the GEO index.
func (s *LocationStore) PruneOffline(ctx context.Context) (int, error) {
	return pruneScript.Run(ctx, s.rdb, []string{s.prefix + "geo", s.prefix + "seen"},
		time.Now().Add(-s.ttl).UnixMilli()).Int()
}
