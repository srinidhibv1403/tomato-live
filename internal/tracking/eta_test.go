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
	loc := func(lat float64) *riders.Location { return &riders.Location{Lat: lat} }

	placed := Estimate(o, nil, 20, 1, now)
	o.Status, o.AcceptedAt = domain.Accepted, new(now.Add(-10*time.Minute))
	cooking := Estimate(o, nil, 20, 1, now)
	o.Status, o.RiderID = domain.Ready, &rider
	ready := Estimate(o, loc(-.005), 20, 1, now)
	o.Status = domain.PickedUp
	riding := Estimate(o, loc(.005), 20, 1, now)
	close := Estimate(o, loc(.018), 20, 1, now)
	prev := placed
	for i, e := range []*ETA{cooking, ready, riding, close} {
		if e.Seconds >= prev.Seconds {
			t.Fatalf("ETA did not shrink at step %d: %d -> %d", i, prev.Seconds, e.Seconds)
		}
		prev = e
	}
	if slow := Estimate(o, loc(.005), 20, 2, now); slow.Seconds <= riding.Seconds {
		t.Error("history factor has no effect")
	}
	if o.Status = domain.Delivered; Estimate(o, nil, 20, 1, now) != nil {
		t.Error("a delivered order has no ETA")
	}
}
