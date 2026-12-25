package domain

import (
	"errors"
	"net/http"
)

// Error is a business error that is safe to show to API clients.
type Error struct {
	Status  int
	Code    string
	Message string
}

func (e *Error) Error() string { return e.Code + ": " + e.Message }

func E(status int, code, msg string) *Error { return &Error{status, code, msg} }

func Invalid(msg string) *Error { return E(http.StatusUnprocessableEntity, "VALIDATION_FAILED", msg) }

var (
	ErrUnauthorized   = E(401, "UNAUTHORIZED", "A valid bearer token is required.")
	ErrForbidden      = E(403, "FORBIDDEN", "You are not allowed to perform this action.")
	ErrOrderNotFound  = E(404, "ORDER_NOT_FOUND", "Order not found.")
	ErrOfferNotFound  = E(404, "OFFER_NOT_FOUND", "Offer not found.")
	ErrOfferExpired   = E(410, "OFFER_EXPIRED", "This offer has expired.")
	ErrOfferResolved  = E(409, "OFFER_NOT_PENDING", "This offer is no longer pending.")
	ErrAssigned       = E(409, "ORDER_ALREADY_ASSIGNED", "This order has already been assigned.")
	ErrNotDispatching = E(409, "ORDER_NOT_DISPATCHABLE", "This order is no longer available for dispatch.")
	ErrCapacity       = E(409, "RIDER_CAPACITY_EXCEEDED", "Rider has no free capacity.")
	ErrUnpaid         = E(409, "PAYMENT_NOT_VERIFIED", "The order cannot be accepted until its payment is verified.")
	ErrLocationDown   = E(503, "LOCATION_UNAVAILABLE", "The location was not stored. Please send it again.")
	ErrStaleLocation  = E(409, "STALE_LOCATION", "A newer location is already stored, or this one is too old.")
)

// As extracts a client-safe error, if err is one.
func As(err error) (*Error, bool) {
	var e *Error
	ok := errors.As(err, &e)
	return e, ok
}
