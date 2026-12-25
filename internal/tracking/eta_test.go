package tracking

import (
	"testing"
	"time"

	"github.com/google/uuid"

	"tomatolive/internal/domain"
	"tomatolive/internal/riders"
)

func TestEstimate(t *testing.T) {
	now := time.Now()
	rider := uuid.New()
	o := domain.Order{Status: domain.Placed, PrepMinutes: 15, Dropoff: domain.Point{Lat: .02}}
	loc := func(lat float64) *riders.Location {
		return &riders.Location{Point: domain.Point{Lat: lat}, ReceivedAt: now.Add(-time.Second)}
	}

	placed := Estimate(o, nil, 20, 1, 15*time.Second, now)
	o.Status, o.AcceptedAt = domain.Accepted, new(now.Add(-10*time.Minute))
	cooking := Estimate(o, nil, 20, 1, 15*time.Second, now)
	o.Status, o.RiderID = domain.Ready, &rider
	ready := Estimate(o, loc(-.005), 20, 1, 15*time.Second, now)
	o.Status = domain.PickedUp
	riding := Estimate(o, loc(.005), 20, 1, 15*time.Second, now)
	close := Estimate(o, loc(.018), 20, 1, 15*time.Second, now)
	prev := placed
	for i, e := range []*ETA{cooking, ready, riding, close} {
		if e.Seconds >= prev.Seconds {
			t.Fatalf("ETA did not shrink at step %d: %d -> %d", i, prev.Seconds, e.Seconds)
		}
		prev = e
	}
	if slow := Estimate(o, loc(.005), 20, 2, 15*time.Second, now); slow.Seconds <= riding.Seconds {
		t.Error("history factor has no effect")
	}
	if o.Status = domain.Delivered; Estimate(o, nil, 20, 1, 15*time.Second, now) != nil {
		t.Error("a delivered order has no ETA")
	}

	o.Status = domain.PickedUp
	for want, l := range map[string]*riders.Location{"live": loc(.01), "unavailable": nil,
		"last_known": {Point: domain.Point{Lat: .01}, ReceivedAt: now.Add(-16 * time.Second)}} {
		if e := Estimate(o, l, 20, 1, 15*time.Second, now); e.RiderPosition != want || e.Seconds <= 0 || !e.Estimated {
			t.Errorf("%s: %+v", want, e)
		}
	}
	// Without a position the whole restaurant-to-customer leg is assumed.
	if a, b := Estimate(o, nil, 20, 1, 15*time.Second, now), Estimate(o, loc(0), 20, 1, 15*time.Second, now); a.Seconds != b.Seconds {
		t.Errorf("fallback distance: %d, want %d", a.Seconds, b.Seconds)
	}
}
