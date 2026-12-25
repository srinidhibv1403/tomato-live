package domain

import "math"

type Point struct {
	Lat float64 `json:"lat"`
	Lng float64 `json:"lng"`
}

// Valid checks coordinate ranges. Redis GEO (Web Mercator) cannot index
// latitudes beyond ±85.05112878, so those are rejected up front.
func (p Point) Valid() bool {
	return !math.IsNaN(p.Lat) && !math.IsNaN(p.Lng) &&
		math.Abs(p.Lat) <= 85.05112878 && math.Abs(p.Lng) <= 180
}

// DistanceKM is the great-circle (haversine) distance.
func DistanceKM(a, b Point) float64 {
	const earthKM = 6371.0
	rad := math.Pi / 180
	dLat, dLng := (b.Lat-a.Lat)*rad, (b.Lng-a.Lng)*rad
	h := math.Pow(math.Sin(dLat/2), 2) +
		math.Cos(a.Lat*rad)*math.Cos(b.Lat*rad)*math.Pow(math.Sin(dLng/2), 2)
	return 2 * earthKM * math.Asin(math.Min(1, math.Sqrt(h)))
}
