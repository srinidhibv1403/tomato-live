package tracking

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"

	"tomatolive/internal/events"
	"tomatolive/internal/platform"
	"tomatolive/internal/riders"
)

const (
	// offerCheck bounds how long a lost notification can go unnoticed. One query
	// covers every connected rider, so it costs the same for one or for hundreds.
	offerCheck = 5 * time.Second
	// offerRetry replaces offerCheck while PostgreSQL does not answer.
	offerRetry = time.Second
	// maxOfferStreams is per rider and process. A phone that loses its signal
	// leaves a dead connection behind, so the newest one always gets in.
	maxOfferStreams = 5
)

var errStreamUnavailable = errors.New("offer stream: no snapshot")

// offerFeed keeps every rider stream of this process up to date from one
// goroutine. PostgreSQL is the only source of what a rider sees; a notification
// just names a rider whose offers should be read now. Reads never overlap, so an
// older list cannot replace a newer one.
type offerFeed struct {
	load func(context.Context, []uuid.UUID) (map[uuid.UUID][]riders.Offer, error)
	hub  *Hub
	wake chan struct{}

	mu      sync.Mutex
	streams map[uuid.UUID][]*offerStream
	dirty   map[uuid.UUID]string // riders to read now, and why
}

type offerStream struct {
	offers  chan []riders.Offer // the latest list that was not sent yet
	evicted chan struct{}
	last    []riders.Offer // nil until the first read
}

func newOfferFeed(h *Hub, load func(context.Context, []uuid.UUID) (map[uuid.UUID][]riders.Offer, error)) *offerFeed {
	return &offerFeed{load: load, hub: h, wake: make(chan struct{}, 1),
		streams: map[uuid.UUID][]*offerStream{}, dirty: map[uuid.UUID]string{}}
}

func (f *offerFeed) open(rider uuid.UUID) *offerStream {
	s := &offerStream{offers: make(chan []riders.Offer, 1), evicted: make(chan struct{})}
	f.mu.Lock()
	defer f.mu.Unlock()
	all := append(f.streams[rider], s)
	if len(all) > maxOfferStreams {
		close(all[0].evicted)
		all = slices.Delete(all, 0, 1)
	}
	f.streams[rider] = all
	f.mark(rider, "connect")
	return s
}

func (f *offerFeed) close(rider uuid.UUID, s *offerStream) {
	f.mu.Lock()
	defer f.mu.Unlock()
	left := slices.DeleteFunc(f.streams[rider], func(o *offerStream) bool { return o == s })
	if len(left) == 0 {
		delete(f.streams, rider)
	} else {
		f.streams[rider] = left
	}
}

// mark asks for a read. The caller holds the lock.
func (f *offerFeed) mark(rider uuid.UUID, why string) {
	if len(f.streams[rider]) == 0 {
		return // polling, or connected to another process
	}
	f.dirty[rider] = why
	select {
	case f.wake <- struct{}{}:
	default:
	}
}

// run serves all streams until the hub closes.
func (f *offerFeed) run() {
	sub := f.hub.newSub(1024)
	defer sub.Close()
	check := time.NewTimer(offerCheck)
	defer check.Stop()
	for {
		everyone := false
		select {
		case <-f.hub.Done():
			return
		case m := <-sub.C:
			if rider, err := uuid.Parse(m.Payload); err == nil {
				f.mu.Lock()
				f.mark(rider, "push")
				f.mu.Unlock()
				continue // the wake-up collects all that arrived meanwhile
			}
			everyone = true // (re)subscribed: notifications may have been lost before
		case <-check.C:
			everyone = true
		case <-f.wake:
		}
		ok := f.refresh(everyone)
		if everyone || !ok {
			f.subscribe(sub)
			wait := offerCheck
			if !ok {
				wait = offerRetry
			}
			check.Reset(wait)
		} else if !sub.topics[events.OffersTopic] {
			f.subscribe(sub)
		}
	}
}

// subscribe listens to Redis only while a rider is connected. Failure is
// harmless: the regular check still finds every offer, and tries again.
func (f *offerFeed) subscribe(sub *Sub) {
	f.mu.Lock()
	idle := len(f.streams) == 0
	f.mu.Unlock()
	if idle {
		sub.Remove(events.OffersTopic)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = sub.request(ctx, events.OffersTopic)
}

// refresh reads the offers of the marked riders, or of everyone, in one query
// and hands each stream its list if that changed.
func (f *offerFeed) refresh(everyone bool) bool {
	f.mu.Lock()
	why := f.dirty
	f.dirty = map[uuid.UUID]string{}
	ids := make([]uuid.UUID, 0, len(why))
	for rider := range f.streams {
		if _, marked := why[rider]; marked || everyone {
			ids = append(ids, rider)
		}
	}
	f.mu.Unlock()
	if len(ids) == 0 {
		return true
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	found, err := f.load(ctx, ids)
	if err != nil {
		f.hub.log.Warn("offer streams: read failed, will retry", "riders", len(ids), "err", err)
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, rider := range ids {
		now := found[rider]
		if now == nil {
			now = []riders.Offer{}
		}
		for _, s := range f.streams[rider] {
			if s.last != nil && slices.Equal(s.last, now) {
				continue // a duplicate notification, or nothing new
			}
			for _, o := range now {
				if !slices.Contains(s.last, o) {
					cause := why[rider]
					if cause == "" {
						cause = "check"
					}
					platform.OffersStreamed.WithLabelValues(cause).Inc()
				}
			}
			s.last = now
			select { // replace a list the client was too slow to take
			case <-s.offers:
			default:
			}
			s.offers <- now
		}
	}
	return true
}

// StreamOffers sends the rider's live offers now and again whenever they
// change. Every event is the complete list, so whatever a client missed while it
// was away is in the first event after it reconnects.
func (t *Tracker) StreamOffers(ctx context.Context, rider uuid.UUID, emit Emit) error {
	s := t.offers.open(rider)
	defer t.offers.close(rider, s)
	first := time.NewTimer(5 * time.Second)
	defer first.Stop()
	end := errStreamUnavailable // until the first list, so the client is told to retry
	beat := time.NewTicker(t.Heartbeat)
	defer beat.Stop()
	beat.Stop() // the first list starts it: a heartbeat would commit to a 200
	for {
		var err error
		select {
		case <-ctx.Done():
			return nil
		case <-t.hub.Done():
			return end
		case <-s.evicted:
			return end
		case <-first.C:
			return end
		case now := <-s.offers:
			first.Stop()
			end = nil
			beat.Reset(t.Heartbeat)
			err = emit("offers", strconv.FormatInt(time.Now().UnixMilli(), 10), map[string]any{"offers": now})
		case <-beat.C: // finds dead connections and keeps proxies from closing live ones
			err = emit("heartbeat", "", map[string]any{"timestamp": time.Now().UTC()})
		}
		if err != nil {
			return err
		}
	}
}
