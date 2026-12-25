package dispatch

import (
	"math"
	"sort"
	"time"

	"github.com/google/uuid"

	"tomatolive/internal/config"
	"tomatolive/internal/domain"
	"tomatolive/internal/riders"
)

// facts is what PostgreSQL knows about a candidate that is allowed to be offered
// the order (active, free slot, not already tried). Ineligible riders never get here,
// so no score can override a capacity or safety rule.
type facts struct {
	Capacity, Reserved      int
	OffersTotal, OffersDone int
	ActiveOrders            int
	// Set only when the rider has exactly one active order.
	OtherStatus       *string
	OtherPickup, Drop domain.Point
}

// Components are the weighted terms; they sum to Score. Lower is better.
type Components struct {
	Distance   float64 `json:"distance"`
	ETA        float64 `json:"eta"`
	Workload   float64 `json:"workload"`
	Freshness  float64 `json:"freshness"`
	Acceptance float64 `json:"acceptance"`
	Batch      float64 `json:"batch"`
}

type Scored struct {
	RiderID    uuid.UUID  `json:"rider_id"`
	Score      float64    `json:"score"`
	DistanceKM float64    `json:"distance_km"`
	EtaMinutes float64    `json:"eta_minutes"`
	Batched    bool       `json:"batched"`
	Silent     bool       `json:"silent"`
	Components Components `json:"components"`
}

const (
	distanceScaleKM  = 3.0  // a rider 3 km away scores 1.0 on distance
	etaScaleMin      = 10.0 // likewise for 10 minutes
	minutesPerOrder  = 4.0  // extra time assumed per order the rider already carries
	minOffersForRate = 5    // below this, acceptance history is noise
	batchPickupKM    = 0.5
	batchDetourRatio = 1.35
)

// rank scores candidates and sorts best first. Distance dominates by design:
// with default weights the other terms only separate riders at similar range.
//
// Riders who have missed several pings come after all responsive ones whatever
// their score. They still count as online until the heartbeat expires, but they
// have probably lost signal, and a wrong guess costs the order a full offer.
func rank(cands []riders.Candidate, known map[uuid.UUID]facts, pickup, drop domain.Point,
	w config.Weights, speedKMH float64, heartbeatTTL, silentAfter time.Duration, batching bool, now time.Time) []Scored {
	out := make([]Scored, 0, len(known))
	for _, c := range cands {
		f, ok := known[c.RiderID]
		if !ok {
			continue
		}
		eta := c.DistanceKM/speedKMH*60 + float64(f.ActiveOrders)*minutesPerOrder
		accept := 1.0
		if f.OffersTotal >= minOffersForRate {
			accept = float64(f.OffersDone) / float64(f.OffersTotal)
		}
		quiet := now.Sub(c.Location.ReceivedAt)
		stale := math.Min(1, math.Max(0, quiet.Seconds()/heartbeatTTL.Seconds()))
		s := Scored{RiderID: c.RiderID, Silent: quiet > silentAfter, DistanceKM: round(c.DistanceKM), EtaMinutes: round(eta), Components: Components{
			Distance:   w.Distance * c.DistanceKM / distanceScaleKM,
			ETA:        w.ETA * eta / etaScaleMin,
			Workload:   w.Workload * float64(f.Reserved) / float64(f.Capacity),
			Freshness:  w.Freshness * stale,
			Acceptance: w.Acceptance * (1 - accept),
		}}
		if batching && canBatch(f, pickup, drop) {
			s.Batched = true
			s.Components.Batch = -w.BatchBonus
		}
		k := s.Components
		s.Score = k.Distance + k.ETA + k.Workload + k.Freshness + k.Acceptance + k.Batch
		out = append(out, s)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Silent != out[j].Silent {
			return out[j].Silent
		}
		return out[i].Score < out[j].Score
	})
	return out
}

// canBatch: the rider has one not-yet-collected order from (almost) the same
// place, and serving both drops is at most 35% longer than the longer one alone.
func canBatch(f facts, pickup, drop domain.Point) bool {
	if f.ActiveOrders != 1 || f.OtherStatus == nil || *f.OtherStatus != string(domain.Ready) {
		return false
	}
	if domain.DistanceKM(f.OtherPickup, pickup) > batchPickupKM {
		return false
	}
	a, b := domain.DistanceKM(pickup, f.Drop), domain.DistanceKM(pickup, drop)
	route := math.Min(a, b) + domain.DistanceKM(f.Drop, drop)
	return route <= math.Max(a, b)*batchDetourRatio
}

func round(f float64) float64 { return math.Round(f*1000) / 1000 }
