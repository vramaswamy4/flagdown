package types

import "testing"

// OSRM returns GeoJSON, which puts longitude first. San Jose is at roughly
// latitude 37, longitude -121, so a swap is obvious.
func TestToProtoReadsGeoJSONOrder(t *testing.T) {
	resp := &OsrmApiResponse{Routes: []OsrmRoute{{
		Distance: 6714.2,
		Duration: 596.9,
		Geometry: OsrmGeometry{Coordinates: [][]float64{
			{-121.906727, 37.269994},
			{-121.919573, 37.317907},
		}},
	}}}

	route := resp.ToProto()
	coords := route.Geometry[0].Coordinates
	if len(coords) != 2 {
		t.Fatalf("got %d coordinates, want 2", len(coords))
	}
	if coords[0].Latitude != 37.269994 || coords[0].Longitude != -121.906727 {
		t.Errorf("first point = (%v, %v), want lat 37.269994, lon -121.906727",
			coords[0].Latitude, coords[0].Longitude)
	}
	if route.Distance != 6714.2 || route.Duration != 596.9 {
		t.Errorf("distance/duration = %v/%v, want 6714.2/596.9", route.Distance, route.Duration)
	}
}
