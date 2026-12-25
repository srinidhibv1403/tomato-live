package tests

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/google/uuid"

	"tomatolive/internal/domain"
	"tomatolive/internal/riders"
)

// go test ./tests -run xxx -bench . -benchtime 3s

// One location ping: the Lua round trip that every rider makes every 5 seconds.
func BenchmarkLocationUpdate(b *testing.B) {
	e := newEnv(b)
	rs, _, _ := e.actors(100, 0, 0, 2)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			r := rs[rand.IntN(len(rs))]
			if _, err := e.app.Locations.Update(e.ctx, r.id, riders.Ping{Point: domain.Point{Lat: 12.97 + rand.Float64()/50, Lng: 77.59}}); err != nil && err != domain.ErrStaleLocation {
				b.Fatal(err)
			}
		}
	})
}

// One full dispatch decision among 100 online riders: GEO search, scoring,
// capacity reservation and offer creation, committed to PostgreSQL.
func BenchmarkDispatch(b *testing.B) {
	e := newEnv(b)
	e.actors(100, 0, 0, 20)
	rest, cust := e.kitchen()
	id := uuid.MustParse(e.readyOrder(rest, cust))
	reset := func() {
		e.exec(`DELETE FROM rider_offers`)
		e.exec(`UPDATE riders SET reserved_slots = 0`)
	}
	for b.Loop() {
		if out := e.process(id.String()); out != "offered" {
			b.Fatal(out)
		}
		b.StopTimer()
		reset()
		b.StartTimer()
	}
}

// The same ping through the whole HTTP stack, including JWT verification.
func BenchmarkLocationHTTP(b *testing.B) {
	e := newEnv(b)
	riders, _, _ := e.actors(100, 0, 0, 2)
	start := time.Now()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			r := riders[rand.IntN(len(riders))]
			e.do("POST", "/api/riders/"+r.id.String()+"/location", r.token, domain.Point{Lat: 12.97, Lng: 77.59})
		}
	})
	b.ReportMetric(float64(b.N)/time.Since(start).Seconds(), "req/s")
}
