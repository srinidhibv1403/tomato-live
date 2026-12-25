package dispatch

import (
	"testing"
	"time"

	"github.com/google/uuid"

	"tomatolive/internal/config"
	"tomatolive/internal/domain"
	"tomatolive/internal/riders"
)

var weights = config.Weights{Distance: .8, ETA: .1, Workload: .04, Freshness: .02, Acceptance: .02, BatchBonus: .1}

func pick(now time.Time, cands []riders.Candidate, known map[uuid.UUID]facts) []Scored {
	return order(false, now, cands, known)
}

func order(strict bool, now time.Time, cands []riders.Candidate, known map[uuid.UUID]facts) []Scored {
	return rank(cands, known, domain.Point{}, domain.Point{Lat: .02}, weights, 20, time.Minute, 15*time.Second, strict, true, now)
}

func cand(km float64, seen time.Time) riders.Candidate {
	return riders.Candidate{RiderID: uuid.New(), DistanceKM: km, Location: riders.Location{ReceivedAt: seen}}
}

func TestScoring(t *testing.T) {
	now := time.Now()
	near, far, unknown := cand(1, now), cand(2, now), cand(.1, now)
	idle := facts{Capacity: 2}
	// Distance decides, and a rider PostgreSQL did not clear is never ranked.
	got := pick(now, []riders.Candidate{far, unknown, near}, map[uuid.UUID]facts{near.RiderID: idle, far.RiderID: idle})
	if len(got) != 2 || got[0].RiderID != near.RiderID {
		t.Fatalf("%+v", got)
	}
	// Even the worst secondary terms cannot beat a rider 1 km closer.
	got = pick(now, []riders.Candidate{far, near}, map[uuid.UUID]facts{
		near.RiderID: {Capacity: 2, Reserved: 1, ActiveOrders: 1, OffersTotal: 10}, far.RiderID: idle})
	if got[0].RiderID != near.RiderID {
		t.Fatal("secondary terms overruled a large distance gap")
	}
	// At equal distance each secondary term breaks the tie.
	a, b := cand(1, now), cand(1, now)
	for name, worse := range map[string]facts{"workload": {Capacity: 2, Reserved: 1}, "acceptance": {Capacity: 2, OffersTotal: 10, OffersDone: 1}} {
		if got := pick(now, []riders.Candidate{a, b}, map[uuid.UUID]facts{a.RiderID: worse, b.RiderID: idle}); got[0].RiderID != b.RiderID {
			t.Errorf("%s did not break the tie", name)
		}
	}
	// A closer rider who stopped pinging is asked only after responsive ones.
	quiet := cand(.1, now.Add(-20*time.Second))
	got = pick(now, []riders.Candidate{quiet, far}, map[uuid.UUID]facts{quiet.RiderID: idle, far.RiderID: idle})
	if got[0].RiderID != far.RiderID || len(got) != 2 || !got[1].Silent {
		t.Errorf("silent rider: %+v", got)
	}
	stale := cand(1, now.Add(-10*time.Second))
	if got := pick(now, []riders.Candidate{stale, b}, map[uuid.UUID]facts{stale.RiderID: idle, b.RiderID: idle}); got[0].RiderID != b.RiderID {
		t.Error("freshness did not break the tie")
	}
}

// The default strategy: nothing but distance decides between responsive riders.
func TestStrictNearest(t *testing.T) {
	now := time.Now()
	idle := facts{Capacity: 2}
	busy := facts{Capacity: 2, Reserved: 1, ActiveOrders: 1, OffersTotal: 10}
	near, far := cand(1.000, now.Add(-14*time.Second)), cand(1.001, now)
	got := order(true, now, []riders.Candidate{far, near}, map[uuid.UUID]facts{near.RiderID: busy, far.RiderID: idle})
	if got[0].RiderID != near.RiderID {
		t.Fatal("a rider one metre farther away was preferred")
	}
	a, b := cand(1, now), cand(1, now)
	known := map[uuid.UUID]facts{a.RiderID: idle, b.RiderID: idle}
	if order(true, now, []riders.Candidate{a, b}, known)[0].RiderID != order(true, now, []riders.Candidate{b, a}, known)[0].RiderID {
		t.Fatal("the tie-break depends on input order")
	}
	stale := cand(.1, now.Add(-20*time.Second))
	got = order(true, now, []riders.Candidate{stale, far}, map[uuid.UUID]facts{stale.RiderID: idle, far.RiderID: idle})
	if got[0].RiderID != far.RiderID || len(got) != 2 {
		t.Fatal("a stale rider must be the last resort")
	}
}

func TestCanBatch(t *testing.T) {
	ready, picked := "READY", "PICKED_UP"
	p, drop := domain.Point{}, domain.Point{Lat: .02}
	ok := facts{ActiveOrders: 1, OtherStatus: &ready, Drop: domain.Point{Lat: .021}}
	if !canBatch(ok, p, drop) {
		t.Error("same pickup and neighbouring drops should batch")
	}
	for name, mut := range map[string]func(*facts){
		"already collected": func(f *facts) { f.OtherStatus = &picked },
		"idle rider":        func(f *facts) { f.ActiveOrders = 0 },
		"two orders":        func(f *facts) { f.ActiveOrders = 2 },
		"far pickup":        func(f *facts) { f.OtherPickup = domain.Point{Lng: .02} },
		"opposite drop":     func(f *facts) { f.Drop = domain.Point{Lat: -.02} },
	} {
		f := ok
		mut(&f)
		if canBatch(f, p, drop) {
			t.Errorf("%s must not batch", name)
		}
	}
}
