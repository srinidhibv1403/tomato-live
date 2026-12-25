// Package domain holds the pure business rules: no I/O, no frameworks.
package domain

import (
	"fmt"
	"time"

	"github.com/google/uuid"
)

type Role string

const (
	RoleCustomer   Role = "customer"
	RoleRestaurant Role = "restaurant"
	RoleRider      Role = "rider"
	RoleAdmin      Role = "admin"
)

// Actor is the authenticated caller.
type Actor struct {
	ID   uuid.UUID
	Role Role
}

type Status string

const (
	Placed    Status = "PLACED"
	Accepted  Status = "ACCEPTED"
	Ready     Status = "READY"
	PickedUp  Status = "PICKED_UP"
	Delivered Status = "DELIVERED"
	Cancelled Status = "CANCELLED"
)

func (s Status) Valid() bool {
	switch s {
	case Placed, Accepted, Ready, PickedUp, Delivered, Cancelled:
		return true
	}
	return false
}

func (s Status) Terminal() bool { return s == Delivered || s == Cancelled }

// next is the single forward path of the state machine.
var next = map[Status]Status{Placed: Accepted, Accepted: Ready, Ready: PickedUp, PickedUp: Delivered}

// CheckTransition decides whether role may move an order from -> to. Ownership
// (is it *their* order?) and payment are checked by the order service.
func CheckTransition(role Role, from, to Status) error {
	if to == Cancelled {
		return checkCancel(role, from)
	}
	if next[from] != to {
		return E(409, "ILLEGAL_TRANSITION", fmt.Sprintf("Cannot move an order from %s to %s.", from, to))
	}
	if role == RoleAdmin {
		return nil
	}
	want := RoleRestaurant
	if to == PickedUp || to == Delivered {
		want = RoleRider
	}
	if role != want {
		return E(403, "FORBIDDEN", fmt.Sprintf("Only the %s can mark an order %s.", want, to))
	}
	return nil
}

func checkCancel(role Role, from Status) error {
	if from.Terminal() {
		return E(409, "ILLEGAL_TRANSITION", fmt.Sprintf("A %s order cannot be cancelled.", from))
	}
	switch role {
	case RoleAdmin:
		return nil
	case RoleCustomer:
		if from == Placed {
			return nil
		}
		return E(409, "CANCELLATION_NOT_ALLOWED", "Customers can only cancel before the restaurant accepts.")
	case RoleRestaurant:
		if from != PickedUp {
			return nil
		}
		return E(409, "CANCELLATION_NOT_ALLOWED", "The order has been picked up; only an admin override can stop it.")
	}
	return ErrForbidden
}

type Item struct {
	MenuItemID *uuid.UUID `json:"menu_item_id,omitempty"`
	Name       string     `json:"name"`
	Quantity   int        `json:"quantity"`
	UnitPrice  Money      `json:"unit_price"`
}

type Order struct {
	ID            uuid.UUID  `json:"id"`
	Status        Status     `json:"status"`
	Total         Money      `json:"total"`
	Currency      string     `json:"currency"`
	PaymentStatus string     `json:"payment_status"`
	CustomerID    uuid.UUID  `json:"customer_id"`
	RestaurantID  uuid.UUID  `json:"restaurant_id"`
	RiderID       *uuid.UUID `json:"rider_id"`
	Items         []Item     `json:"items,omitempty"`
	Dropoff       Point      `json:"dropoff"`
	Pickup        Point      `json:"pickup"`
	CancelReason  *string    `json:"cancel_reason,omitempty"`
	CreatedAt     time.Time  `json:"created_at"`
	PaidAt        *time.Time `json:"paid_at,omitempty"`
	AcceptedAt    *time.Time `json:"accepted_at,omitempty"`
	ReadyAt       *time.Time `json:"ready_at,omitempty"`
	AssignedAt    *time.Time `json:"assigned_at,omitempty"`
	PickedUpAt    *time.Time `json:"picked_up_at,omitempty"`
	DeliveredAt   *time.Time `json:"delivered_at,omitempty"`
	CancelledAt   *time.Time `json:"cancelled_at,omitempty"`
	PrepMinutes   int        `json:"-"`
}

// VisibleTo implements role-based read access to a single order.
func (o Order) VisibleTo(a Actor) bool {
	switch a.Role {
	case RoleAdmin:
		return true
	case RoleCustomer:
		return o.CustomerID == a.ID
	case RoleRestaurant:
		return o.RestaurantID == a.ID
	case RoleRider:
		return o.RiderID != nil && *o.RiderID == a.ID
	}
	return false
}
