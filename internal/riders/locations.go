// Package riders owns rider state: hot locations (Redis), capacity and offers (PostgreSQL).
package riders

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"tomatolive/internal/domain"
	"tomatolive/internal/events"
	"tomatolive/internal/platform"
)

// Location is a rider's last known position.
type Location struct {
	domain.Point
	RecordedAt time.Time `json:"recorded_at"` // device time
	ReceivedAt time.Time `json:"-"`           // server time, drives freshness
	Seq        *int64    `json:"-"`           // the device's own counter, if it sends one
}

// LocationStore keeps live positions only in Redis: one Lua round trip per
// ping and no PostgreSQL write.
//
//	geo        GEO set of all riders            (candidate search)
//	seen       ZSET rider -> last server time   (lets the janitor prune geo)
//	hb:<id>    "ts|rx|lat|lng|seq", 60s TTL     (existence == rider is online)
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
	updateTimeout = 2 * time.Second // including the client's own retries
	maxSeq        = 1 << 53         // Lua numbers are exact up to here
	HistoryStream = "stream:locations"
)

// The stale check and the writes must be one atomic step: two pings arriving
// out of order on different API instances must never move a rider backwards.
//
// Returns 1 = stored, 0 = duplicate, -1 = older than what is stored. When both
// pings carry a sequence number it decides, because a phone's clock can jump;
// otherwise the device timestamp does. A duplicate changes nothing, not even the
// heartbeat: a replayed packet does not prove that the rider is still there.
var updateScript = redis.NewScript(`
local cur = redis.call('GET', KEYS[2])
local seq = ARGV[8]
if cur then
  local ts, lat, lng, last = string.match(cur, '^(%d+)|%d+|([^|]+)|([^|]+)|?(%d*)$')
  if seq ~= '' and last ~= '' then
    if tonumber(seq) == tonumber(last) then return 0 end
    if tonumber(seq) < tonumber(last) then return -1 end
  elseif tonumber(ARGV[2]) < tonumber(ts) then
    return -1
  elseif ARGV[2] == ts and ARGV[4] == lat and ARGV[5] == lng then
    return 0
  end
  if seq == '' then seq = last end
end
local v = table.concat({ARGV[2], ARGV[3], ARGV[4], ARGV[5], seq}, '|')
redis.call('SET', KEYS[2], v, 'PX', ARGV[6])
redis.call('GEOADD', KEYS[1], ARGV[5], ARGV[4], ARGV[1])
redis.call('ZADD', KEYS[3], ARGV[3], ARGV[1])
redis.call('PUBLISH', KEYS[5], v)
if redis.call('SET', KEYS[4], '1', 'NX', 'PX', ARGV[7]) then
  redis.call('XADD', KEYS[6], 'MAXLEN', '~', '20000', '*', 'rider', ARGV[1], 'v', v)
end
return 1`)

func (s *LocationStore) args(id uuid.UUID, p domain.Point, recorded, received time.Time, seq *int64) ([]string, []any) {
	sid, s8 := id.String(), ""
	if seq != nil {
		s8 = strconv.FormatInt(*seq, 10)
	}
	return []string{s.prefix + "geo", s.prefix + "hb:" + sid, s.prefix + "seen", s.prefix + "sample:" + sid,
			s.prefix + events.LocationTopic(id), s.prefix + HistoryStream},
		[]any{sid, recorded.UnixMilli(), received.UnixMilli(), fmtF(p.Lat), fmtF(p.Lng),
			s.ttl.Milliseconds(), sampleEvery.Milliseconds(), s8}
}

func fmtF(f float64) string { return strconv.FormatFloat(f, 'f', 7, 64) }

// Ping is one position report. RecordedAt nil means "now"; Seq is optional.
type Ping struct {
	domain.Point
	RecordedAt *time.Time
	Seq        *int64
}

// Receipt confirms that a ping is stored (or already was, if Duplicate).
type Receipt struct {
	ReceivedAt time.Time
	Duplicate  bool
}

// Update stores a ping. It succeeds only after Redis has confirmed the write;
// if that cannot be established in time the caller gets ErrLocationDown and
// should send the ping again, which is safe because duplicates are recognised.
func (s *LocationStore) Update(ctx context.Context, id uuid.UUID, p Ping) (Receipt, error) {
	r, err := s.update(ctx, id, p)
	result := "stored"
	switch {
	case errors.Is(err, domain.ErrLocationDown):
		result = "unavailable"
	case errors.Is(err, domain.ErrStaleLocation):
		result = "stale"
	case err != nil:
		result = "invalid"
	case r.Duplicate:
		result = "duplicate"
	}
	platform.LocationUpdates.WithLabelValues(result).Inc()
	return r, err
}

func (s *LocationStore) update(ctx context.Context, id uuid.UUID, p Ping) (Receipt, error) {
	if !p.Valid() {
		return Receipt{}, domain.Invalid("lat must be within ±85.05 and lng within ±180.")
	}
	if p.Seq != nil && (*p.Seq < 0 || *p.Seq >= maxSeq) {
		return Receipt{}, domain.Invalid("seq must be between 0 and 2^53.")
	}
	now := time.Now()
	rec := now
	if p.RecordedAt != nil {
		rec = *p.RecordedAt
	}
	if rec.After(now.Add(maxClockAhead)) {
		// Accepting it would make every later honest ping look stale.
		return Receipt{}, domain.Invalid("timestamp is in the future.")
	}
	if now.Sub(rec) > s.ttl {
		return Receipt{}, domain.ErrStaleLocation
	}
	ctx, cancel := context.WithTimeout(ctx, updateTimeout)
	defer cancel()
	keys, args := s.args(id, p.Point, rec, now, p.Seq)
	n, err := updateScript.Run(ctx, s.rdb, keys, args...).Int()
	if err != nil {
		return Receipt{}, fmt.Errorf("%w: %w", domain.ErrLocationDown, err)
	}
	if n < 0 {
		return Receipt{}, domain.ErrStaleLocation
	}
	return Receipt{now.UTC(), n == 0}, nil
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
			keys, args := s.args(id, pt, now.Add(-s.ttl/2), now, nil)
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
	if len(f) == 4 { // written by a version without sequence numbers
		f = append(f, "")
	}
	if len(f) != 5 {
		return nil, fmt.Errorf("bad location value %q", v)
	}
	ts, e1 := strconv.ParseInt(f[0], 10, 64)
	rx, e2 := strconv.ParseInt(f[1], 10, 64)
	lat, e3 := strconv.ParseFloat(f[2], 64)
	lng, e4 := strconv.ParseFloat(f[3], 64)
	if e1 != nil || e2 != nil || e3 != nil || e4 != nil {
		return nil, fmt.Errorf("bad location value %q", v)
	}
	loc := &Location{Point: domain.Point{Lat: lat, Lng: lng}, RecordedAt: time.UnixMilli(ts).UTC(), ReceivedAt: time.UnixMilli(rx).UTC()}
	if f[4] != "" {
		seq, err := strconv.ParseInt(f[4], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("bad location value %q", v)
		}
		loc.Seq = &seq
	}
	return loc, nil
}

type Candidate struct {
	RiderID    uuid.UUID
	DistanceKM float64
	Location   Location
	Offline    bool
}

// Nearby returns the riders around p, nearest first. These are only
// *candidates*: PostgreSQL decides who really has capacity. Riders whose
// heartbeat has expired but who are still in the GEO set come with Offline set;
// they are reported so that a decision can be explained, never to be chosen.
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
		id, err := uuid.Parse(h.Name)
		if err != nil {
			continue
		}
		v, ok := vals[i].(string)
		if !ok {
			out = append(out, Candidate{RiderID: id, DistanceKM: h.Dist, Offline: true})
			continue
		}
		loc, err := ParseLocation(v)
		if err != nil {
			continue
		}
		out = append(out, Candidate{RiderID: id, DistanceKM: h.Dist, Location: *loc})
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
