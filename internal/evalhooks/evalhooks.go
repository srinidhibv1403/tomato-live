// Package evalhooks seeds disposable actors for automated evaluation. Its route
// is registered only when ENABLE_EVAL_HOOKS=true, and it can never mint admins.
package evalhooks

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tomatolive/internal/auth"
	"tomatolive/internal/domain"
	"tomatolive/internal/riders"
)

type Service struct {
	db     *pgxpool.Pool
	locs   *riders.LocationStore
	tokens *auth.Tokens
}

func NewService(db *pgxpool.Pool, l *riders.LocationStore, t *auth.Tokens) *Service {
	return &Service{db, l, t}
}

type Request struct {
	Riders        int           `json:"riders"`
	Restaurants   int           `json:"restaurants"`
	Customers     int           `json:"customers"`
	Near          *domain.Point `json:"near"`
	RiderCapacity *int          `json:"rider_capacity"`
}

type Actor struct {
	ID    uuid.UUID `json:"id"`
	Token string    `json:"token"`
}

type RiderActor struct {
	Actor
	Capacity int `json:"capacity"`
}

type Response struct {
	Riders      []RiderActor `json:"riders"`
	Restaurants []Actor      `json:"restaurants"`
	Customers   []Actor      `json:"customers"`
}

const (
	maxPerRole  = 1000
	riderSpread = 2.0 // km around "near"
	placeSpread = 1.5
)

func (s *Service) Create(ctx context.Context, in Request) (*Response, error) {
	capacity := 2
	if in.RiderCapacity != nil {
		capacity = *in.RiderCapacity
	}
	near := domain.Point{Lat: 12.9716, Lng: 77.5946}
	if in.Near != nil {
		near = *in.Near
	}
	for _, n := range []int{in.Riders, in.Restaurants, in.Customers} {
		if n < 0 || n > maxPerRole {
			return nil, domain.Invalid(fmt.Sprintf("Each actor count must be between 0 and %d.", maxPerRole))
		}
	}
	if capacity < 1 || capacity > 20 || !near.Valid() || math.Abs(near.Lat) > 85 {
		return nil, domain.Invalid("rider_capacity must be 1-20 and near must be a valid coordinate.")
	}

	out := &Response{Riders: []RiderActor{}, Restaurants: []Actor{}, Customers: []Actor{}}
	riderPts := map[uuid.UUID]domain.Point{}
	var users, customers, restaurants, riderRows [][]any
	mint := func(role domain.Role, i int) (Actor, error) {
		a := domain.Actor{ID: uuid.New(), Role: role}
		users = append(users, []any{a.ID, role, fmt.Sprintf("Eval %s %d", role, i+1)})
		tok, err := s.tokens.Issue(a)
		return Actor{a.ID, tok}, err
	}
	for i := range in.Riders {
		a, err := mint(domain.RoleRider, i)
		if err != nil {
			return nil, err
		}
		out.Riders = append(out.Riders, RiderActor{a, capacity})
		riderRows = append(riderRows, []any{a.ID, capacity})
		riderPts[a.ID] = scatter(near, riderSpread)
	}
	for i := range in.Restaurants {
		a, err := mint(domain.RoleRestaurant, i)
		if err != nil {
			return nil, err
		}
		p := scatter(near, placeSpread)
		out.Restaurants = append(out.Restaurants, a)
		restaurants = append(restaurants, []any{a.ID, p.Lat, p.Lng, true})
	}
	for i := range in.Customers {
		a, err := mint(domain.RoleCustomer, i)
		if err != nil {
			return nil, err
		}
		p := scatter(near, placeSpread)
		out.Customers = append(out.Customers, a)
		customers = append(customers, []any{a.ID, p.Lat, p.Lng})
	}

	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		for _, c := range []struct {
			table string
			cols  []string
			rows  [][]any
		}{
			{"users", []string{"id", "role", "name"}, users},
			{"riders", []string{"id", "capacity"}, riderRows},
			{"restaurants", []string{"id", "lat", "lng", "allow_open_items"}, restaurants},
			{"customers", []string{"id", "default_lat", "default_lng"}, customers},
		} {
			if _, err := tx.CopyFrom(ctx, pgx.Identifier{c.table}, c.cols, pgx.CopyFromRows(c.rows)); err != nil {
				return fmt.Errorf("seed %s: %w", c.table, err)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(riderPts) > 0 {
		if err := s.locs.Seed(ctx, riderPts); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// scatter returns a uniformly random point within radiusKM of c.
func scatter(c domain.Point, radiusKM float64) domain.Point {
	r, theta := radiusKM*math.Sqrt(rand.Float64()), rand.Float64()*2*math.Pi
	p := domain.Point{
		Lat: c.Lat + r*math.Sin(theta)/111.0,
		Lng: c.Lng + r*math.Cos(theta)/(111.0*math.Cos(c.Lat*math.Pi/180)),
	}
	if p.Lng > 180 {
		p.Lng -= 360
	} else if p.Lng < -180 {
		p.Lng += 360
	}
	return p
}
