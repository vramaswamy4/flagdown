package main

import (
	"flagdown/shared/geo"
	"math"
	"testing"
	"time"
)

// Two segments due north, 0.01° of latitude each: about 1112 m apiece.
func TestPathMovesAtTheSimulatedSpeed(t *testing.T) {
	p := newPath([]point{{37.00, -122}, {37.01, -122}, {37.02, -122}})
	start := p.position()

	// 30 km/h for 60 s is 500 m: still on the first segment.
	if p.advance(time.Minute) {
		t.Fatal("finished early")
	}
	pos := p.position()
	if got := geo.DistanceMeters(start.Latitude, start.Longitude, pos.Latitude, pos.Longitude); math.Abs(got-500) > 1 {
		t.Errorf("moved %.1f m, want 500", got)
	}

	// Another 150 s is 1250 m more: past the corner onto the second segment.
	if p.advance(150 * time.Second) {
		t.Fatal("finished early")
	}
	if p.seg != 1 {
		t.Errorf("on segment %d, want 1", p.seg)
	}

	// Plenty more reaches the end and stays there.
	if !p.advance(time.Hour) || p.position() != (point{37.02, -122}) {
		t.Errorf("didn't stop at the end: %+v", p.position())
	}
}

func TestRandomPointsStayInTheRadius(t *testing.T) {
	c := point{37.7749, -122.4194}
	for range 1000 {
		p := randomPointNear(c, 3000)
		if d := geo.DistanceMeters(c.Latitude, c.Longitude, p.Latitude, p.Longitude); d > 3001 {
			t.Fatalf("%+v is %.0f m out", p, d)
		}
	}
}
