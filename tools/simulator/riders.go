package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"time"
)

// Demand isn't uniform: most requests start near a few busy places. The
// offsets are in meters from the fleet's center, so the pattern moves with
// -center; around San Francisco's default they land near Union Square, the
// Mission and the Financial District.
var hotspots = []struct {
	north, east, spread float64
	weight              int
}{
	{1450, 1050, 500, 4}, // Union Square
	{-1650, 380, 600, 3}, // the Mission
	{2550, 1950, 450, 3}, // Financial District
	{0, 0, 3000, 2},      // anywhere in the area
}

// requestRides asks for rides at random intervals averaging -rides a minute,
// the way the web app's rider screen does: a preview, then a start with the
// fare for a random package.
func requestRides(ctx context.Context, run string, center point, packages []string) {
	n := 0
	for {
		// Exponential gaps make arrivals a Poisson process, like real requests.
		gap := time.Duration(rand.ExpFloat64() / *ridesPM * float64(time.Minute))
		sleep(ctx, gap)
		if ctx.Err() != nil {
			return
		}
		n++
		rider := fmt.Sprintf("sim-rider-%s-%d", run, n)
		pickup := demandPoint(center)
		dest := randomPointNear(center, *radiusKm*1000)
		pkg := packages[rand.IntN(len(packages))]
		if err := requestRide(ctx, rider, pickup, dest, pkg); err != nil {
			stats.requestFailed.Add(1)
			log.Printf("%s: ride request: %v", rider, err)
			continue
		}
		stats.requested.Add(1)
	}
}

func demandPoint(center point) point {
	total := 0
	for _, h := range hotspots {
		total += h.weight
	}
	pick := rand.IntN(total)
	for _, h := range hotspots {
		if pick < h.weight {
			c := point{
				center.Latitude + h.north/111320,
				center.Longitude + h.east/(111320*cosDeg(center.Latitude)),
			}
			return randomPointNear(c, h.spread)
		}
		pick -= h.weight
	}
	return center
}

func requestRide(ctx context.Context, rider string, pickup, dest point, pkg string) error {
	var preview struct {
		Data struct {
			RideFares []struct {
				ID          string `json:"id"`
				PackageSlug string `json:"packageSlug"`
			} `json:"rideFares"`
		} `json:"data"`
	}
	if err := post(ctx, "/trip/preview", map[string]any{"userID": rider, "pickup": pickup, "destination": dest}, &preview); err != nil {
		return err
	}
	for _, f := range preview.Data.RideFares {
		if f.PackageSlug == pkg {
			return post(ctx, "/trip/start", map[string]any{"userID": rider, "rideFareID": f.ID}, nil)
		}
	}
	return fmt.Errorf("no %s fare in the preview", pkg)
}

func post(ctx context.Context, path string, body, out any) error {
	b, _ := json.Marshal(body)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, *gateway+path, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("%s: %s", path, resp.Status)
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}
