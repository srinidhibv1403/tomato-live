// Package analytics derives operational metrics and delay reasons from stored data.
package analytics

import (
	"fmt"
	"time"

	"tomatolive/internal/domain"
)

type Category string

const (
	PrepDelay     Category = "RESTAURANT_PREPARATION_DELAY"
	NoRiders      Category = "RIDER_UNAVAILABLE"
	DispatchDelay Category = "DISPATCH_DELAY"
	// TrafficDelay is part of the API contract but is never returned: no
	// traffic source is integrated, and guessing would be dishonest.
	TrafficDelay  Category = "TRAFFIC_DELAY"
	LocationStale Category = "RIDER_LOCATION_STALE"
	PaymentDelay  Category = "PAYMENT_DELAY"
	Unknown       Category = "UNKNOWN"
)

type Delay struct {
	IsDelayed         bool     `json:"is_delayed"`
	Category          Category `json:"delay_category"`
	Evidence          []string `json:"evidence"`
	Confidence        float64  `json:"confidence"`
	RecommendedAction string   `json:"recommended_operational_action"`
}

// DelayFacts are the recorded facts the classifier may use, and nothing else.
type DelayFacts struct {
	Order          domain.Order
	OffersMissed   int // expired or rejected
	OffersTotal    int
	RiderOnline    bool
	LocationKnown  bool // false when RiderOnline was not looked up (batch reports)
	ExpectedRideMn float64
	Now            time.Time
}

// Thresholds after which a stage counts as late.
const (
	payLimit      = 2 * time.Minute
	acceptLimit   = 3 * time.Minute
	dispatchLimit = time.Minute
	pickupLimit   = 15 * time.Minute
)

// Classify finds the stage that overran the most and explains it from facts.
func Classify(f DelayFacts) Delay {
	o := f.Order
	if o.Status == domain.Cancelled {
		return Delay{Category: Unknown, Evidence: []string{"The order was cancelled."}, Confidence: 1, RecommendedAction: "None."}
	}
	// until returns the end of a stage: its timestamp, or now if still running.
	until := func(t *time.Time) time.Time {
		if t != nil {
			return *t
		}
		return f.Now
	}
	type finding struct {
		over time.Duration
		d    Delay
	}
	var worst finding
	consider := func(over time.Duration, c Category, conf float64, action string, ev ...string) {
		if over > worst.over {
			worst = finding{over, Delay{true, c, ev, conf, action}}
		}
	}
	mins := func(d time.Duration) string { return fmt.Sprintf("%.1f minutes", d.Minutes()) }

	pay := until(o.PaidAt).Sub(o.CreatedAt)
	state := "Payment is still not verified"
	if o.PaidAt != nil {
		state = "Payment was verified"
	}
	consider(pay-payLimit, PaymentDelay, 0.95, "Ask the customer to complete or retry the payment; check the provider's webhook deliveries.",
		fmt.Sprintf("%s %s after the order was placed.", state, mins(pay)))

	if o.PaidAt != nil {
		d := until(o.AcceptedAt).Sub(*o.PaidAt)
		consider(d-acceptLimit, PrepDelay, 0.85, "Call the restaurant and ask them to accept the order.",
			fmt.Sprintf("The restaurant took %s to accept after payment.", mins(d)))
	}
	if o.AcceptedAt != nil {
		d := until(o.ReadyAt).Sub(*o.AcceptedAt)
		consider(d-time.Duration(o.PrepMinutes)*time.Minute, PrepDelay, 0.95, "Contact the restaurant for a revised ready time.",
			fmt.Sprintf("Preparation has taken %s; this restaurant's normal time is %d minutes.", mins(d), o.PrepMinutes))
	}
	if o.ReadyAt != nil {
		d := until(o.AssignedAt).Sub(*o.ReadyAt)
		ev := fmt.Sprintf("The food waited %s for a rider to be assigned.", mins(d))
		if f.OffersTotal == 0 {
			consider(d-dispatchLimit, NoRiders, 0.9, "Bring more riders online near the restaurant.", ev, "No eligible rider was available to receive an offer.")
		} else {
			consider(d-dispatchLimit, DispatchDelay, 0.85, "Contact nearby riders directly; review why offers are being missed.",
				ev, fmt.Sprintf("%d of %d offers expired or were rejected.", f.OffersMissed, f.OffersTotal))
		}
	}
	ride := time.Duration(f.ExpectedRideMn * 1.5 * float64(time.Minute))
	if o.AssignedAt != nil && o.ReadyAt != nil {
		d := until(o.PickedUpAt).Sub(*o.AssignedAt)
		consider(d-pickupLimit, Unknown, 0.4, "Contact the rider.",
			fmt.Sprintf("The rider took %s to collect the order after accepting.", mins(d)), "No recorded reason explains this.")
	}
	if o.PickedUpAt != nil {
		d := until(o.DeliveredAt).Sub(*o.PickedUpAt)
		consider(d-max(ride, 10*time.Minute), Unknown, 0.4, "Contact the rider.",
			fmt.Sprintf("The rider has been carrying the order for %s; about %.0f minutes was expected.", mins(d), f.ExpectedRideMn),
			"No traffic source is integrated, so traffic can be neither confirmed nor ruled out.")
	}
	// A silent assigned rider is a live problem whatever the clock says.
	if f.LocationKnown && !f.RiderOnline && o.RiderID != nil && !o.Status.Terminal() &&
		(worst.over <= 0 || worst.d.Category == Unknown) {
		return Delay{true, LocationStale, []string{"The assigned rider has not sent a location for over 60 seconds."},
			0.8, "Call the rider; reassign through an admin if they cannot be reached."}
	}
	if worst.over > 0 {
		return worst.d
	}
	return Delay{Category: Unknown, Evidence: []string{"Every completed or running stage is within its normal time."},
		Confidence: 0.9, RecommendedAction: "None; the order is on track."}
}
