package tracking

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"tomatolive/internal/riders"
)

// shelf stands in for PostgreSQL and counts queries. Redis is unreachable.
type shelf struct {
	mu     sync.Mutex
	offers map[uuid.UUID][]riders.Offer
	down   atomic.Bool
	reads  atomic.Int64
}

func (s *shelf) load(_ context.Context, ids []uuid.UUID) (map[uuid.UUID][]riders.Offer, error) {
	s.reads.Add(1)
	if s.down.Load() {
		return nil, errors.New("database is down")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[uuid.UUID][]riders.Offer{}
	for _, id := range ids {
		out[id] = s.offers[id]
	}
	return out, nil
}

func (s *shelf) put(rider uuid.UUID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.offers[rider] = append([]riders.Offer{{OfferID: uuid.New()}}, s.offers[rider]...)
}

func newTestTracker(t *testing.T) (*Tracker, *shelf) {
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
	hub := NewHub(rdb, "", slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(func() { hub.Close(); rdb.Close() })
	s := &shelf{offers: map[uuid.UUID][]riders.Offer{}}
	f := newOfferFeed(hub, s.load)
	go f.run()
	return &Tracker{hub: hub, offers: f, Heartbeat: 50 * time.Millisecond}, s
}

func TestIdleOfferStreamSendsHeartbeatsWithoutQueries(t *testing.T) {
	t.Parallel()
	tr, s := newTestTracker(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	n := map[string]int{}
	if err := tr.StreamOffers(ctx, uuid.New(), func(event, _ string, _ any) error { n[event]++; return nil }); err != nil {
		t.Fatal(err)
	}
	if n["offers"] != 1 || n["heartbeat"] < 5 || s.reads.Load() > 2 {
		t.Fatalf("events %v, %d queries", n, s.reads.Load())
	}
}

func TestOfferFeedSharesQueries(t *testing.T) {
	t.Parallel()
	tr, s := newTestTracker(t)
	const n = 300
	ids := make([]uuid.UUID, n)
	streams := make([]*offerStream, n)
	for i := range ids {
		ids[i] = uuid.New()
		streams[i] = tr.offers.open(ids[i])
	}
	for _, st := range streams {
		<-st.offers
	}
	before := s.reads.Load()
	for _, id := range ids {
		s.put(id)
	}
	tr.offers.mu.Lock()
	for _, id := range ids {
		tr.offers.mark(id, "push")
	}
	tr.offers.mu.Unlock()
	for i, st := range streams {
		if got := <-st.offers; len(got) != 1 {
			t.Fatalf("rider %d: %v", i, got)
		}
	}
	if q := s.reads.Load() - before; q > 3 {
		t.Fatalf("%d queries for %d riders", q, n)
	}
	for i, st := range streams {
		tr.offers.close(ids[i], st)
	}
	if len(tr.offers.streams) != 0 {
		t.Fatalf("%d riders left behind", len(tr.offers.streams))
	}
}

// A client that does not read holds back nobody and ends up with the newest list.
func TestSlowOfferStream(t *testing.T) {
	t.Parallel()
	tr, s := newTestTracker(t)
	rider := uuid.New()
	slow := tr.offers.open(rider)
	quick := tr.offers.open(rider)
	<-quick.offers
	for i := range 5 {
		s.put(rider)
		tr.offers.mu.Lock()
		tr.offers.mark(rider, "push")
		tr.offers.mu.Unlock()
		if got := <-quick.offers; len(got) != i+1 {
			t.Fatalf("step %d: %v", i, got)
		}
	}
	if got := <-slow.offers; len(got) != 5 {
		t.Fatalf("the slow client got an old list: %v", got)
	}
}

func TestOfferStreamSurvivesDatabaseOutage(t *testing.T) {
	t.Parallel()
	tr, s := newTestTracker(t)
	rider := uuid.New()
	st := tr.offers.open(rider)
	<-st.offers
	s.down.Store(true)
	s.put(rider)
	tr.offers.mu.Lock()
	tr.offers.mark(rider, "push")
	tr.offers.mu.Unlock()
	time.Sleep(1200 * time.Millisecond)
	s.down.Store(false)
	select {
	case got := <-st.offers:
		if len(got) != 1 {
			t.Fatal(got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the offer was not found after the outage")
	}
}

// The database never answers, so there is nothing truthful to send.
func TestOfferStreamWithoutFirstListFails(t *testing.T) {
	t.Parallel()
	tr, s := newTestTracker(t)
	s.down.Store(true)
	err := tr.StreamOffers(t.Context(), uuid.New(), func(string, string, any) error { t.Error("sent something"); return nil })
	if !errors.Is(err, errStreamUnavailable) {
		t.Fatal(err)
	}
}
