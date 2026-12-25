package support

import (
	"fmt"
	"strings"

	"tomatolive/internal/analytics"
	"tomatolive/internal/domain"
)

func has(s string, words ...string) bool {
	for _, w := range words {
		if strings.Contains(s, w) {
			return true
		}
	}
	return false
}

// ruleAnswer is the deterministic fallback: a template filled with stored facts.
func ruleAnswer(question string, f Facts, d analytics.Delay) string {
	q := strings.ToLower(question)
	state := describe(f)
	if f.Status.Terminal() {
		return state
	}
	eta := ""
	if f.ETA != nil {
		eta = fmt.Sprintf(" The estimated time to delivery is about %d minutes.", f.ETA.Minutes)
	}
	switch {
	case has(q, "late", "delay", "why", "taking", "slow", "long"):
		if !d.IsDelayed {
			return "Your order is not running late. " + state + eta
		}
		return "Sorry, your order is running late. " + strings.Join(d.Evidence, " ") + eta
	case has(q, "rider", "driver", "courier", "assigned"):
		if f.RiderAssigned {
			return "Yes, a rider has been assigned to your order. " + state + eta
		}
		return "No rider has been assigned yet. " + state
	case has(q, "when", "arrive", "eta", "how much time", "where"):
		if f.RiderAssigned && f.RiderLocation == nil {
			eta += " The rider's live location is not available right now."
		}
		return state + eta
	}
	return state + eta
}

func describe(f Facts) string {
	switch f.Status {
	case domain.Placed:
		if f.PaymentStatus != "PAID" {
			return "Your order is placed and is waiting for payment confirmation."
		}
		return "Your order is placed and paid, and is waiting for the restaurant to accept it."
	case domain.Accepted:
		return "The restaurant is preparing your order."
	case domain.Ready:
		if f.RiderAssigned {
			return "Your food is ready and the rider is on the way to collect it."
		}
		return "Your food is ready and we are finding a rider."
	case domain.PickedUp:
		return "The rider has picked up your order and is on the way to you."
	case domain.Delivered:
		return "Your order has been delivered."
	}
	return "Your order was cancelled."
}
