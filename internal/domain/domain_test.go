package domain

import (
	"encoding/json"
	"math"
	"testing"
)

// The whole transition table: every (role, from, to) not listed must fail.
func TestTransitionTable(t *testing.T) {
	type key struct {
		r        Role
		from, to Status
	}
	allowed := map[key]bool{
		{RoleRestaurant, Placed, Accepted}: true, {RoleRestaurant, Accepted, Ready}: true,
		{RoleRider, Ready, PickedUp}: true, {RoleRider, PickedUp, Delivered}: true,
		{RoleCustomer, Placed, Cancelled}:   true,
		{RoleRestaurant, Placed, Cancelled}: true, {RoleRestaurant, Accepted, Cancelled}: true, {RoleRestaurant, Ready, Cancelled}: true,
		{RoleAdmin, Placed, Accepted}: true, {RoleAdmin, Accepted, Ready}: true, {RoleAdmin, Ready, PickedUp}: true, {RoleAdmin, PickedUp, Delivered}: true,
		{RoleAdmin, Placed, Cancelled}: true, {RoleAdmin, Accepted, Cancelled}: true, {RoleAdmin, Ready, Cancelled}: true, {RoleAdmin, PickedUp, Cancelled}: true,
	}
	all := []Status{Placed, Accepted, Ready, PickedUp, Delivered, Cancelled}
	for _, r := range []Role{RoleCustomer, RoleRestaurant, RoleRider, RoleAdmin} {
		for _, from := range all {
			for _, to := range all {
				if err := CheckTransition(r, from, to); (err == nil) != allowed[key{r, from, to}] {
					t.Errorf("%s: %s -> %s: err = %v", r, from, to, err)
				}
			}
		}
	}
}

func TestMoney(t *testing.T) {
	for in, want := range map[string]Money{"500": 50000, "499.5": 49950, "0.01": 1, "500.00": 50000} {
		var m Money
		if err := json.Unmarshal([]byte(in), &m); err != nil || m != want {
			t.Errorf("%s -> %d, %v", in, m, err)
		}
	}
	for _, in := range []string{"1.005", `"5"`, "1e3", "true", "99999999999999999999"} {
		var m Money
		if json.Unmarshal([]byte(in), &m) == nil {
			t.Errorf("%s was accepted as %d", in, m)
		}
	}
	for m, want := range map[Money]string{50000: "500", 49950: "499.5", 1: "0.01", 1005: "10.05"} {
		if m.String() != want {
			t.Errorf("%d -> %s, want %s", m, m, want)
		}
	}
}

func TestDistance(t *testing.T) {
	d := DistanceKM(Point{12.9716, 77.5946}, Point{13.0827, 80.2707}) // Bengaluru - Chennai
	if math.Abs(d-290) > 3 {
		t.Fatalf("%.1f km", d)
	}
}
