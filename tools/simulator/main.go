// Command simulator runs a fleet of drivers against the gateway. Each one is a
// real WebSocket client, as the web app's driver screen is: it registers,
// drives OSRM routes around the city reporting its position every few
// seconds, and answers trip offers. An accepted trip is driven to the pickup
// and on to the destination, then the driver goes back to cruising.
//
//	go run ./tools/simulator -drivers 30
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"flagdown/shared/geo"

	"github.com/gorilla/websocket"
)

var (
	gateway   = flag.String("gateway", "http://localhost:8081", "API gateway base URL")
	osrmURL   = flag.String("osrm", "http://router.project-osrm.org", "OSRM base URL")
	count     = flag.Int("drivers", 30, "number of drivers")
	center    = flag.String("center", "37.7749,-122.4194", "lat,lon the fleet drives around (default: San Francisco)")
	radiusKm  = flag.Float64("radius", 3, "how far from the center drivers start and cruise, in km")
	speed     = flag.Float64("speed", 1, "speed multiplier; 1 is about 30 km/h")
	every     = flag.Duration("every", 5*time.Second, "how often each driver reports its position")
	acceptP   = flag.Float64("accept", 0.8, "probability a driver accepts an offer")
	pkgs      = flag.String("packages", "sedan,sedan,sedan,suv,van,luxury", "packages to draw drivers from; repeat one to weight it")
	ridesPM   = flag.Float64("rides", 4, "ride requests per minute from simulated riders; 0 for none")
	baseSpeed = 30 / 3.6 // meters per second
)

type point struct {
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
}

func main() {
	flag.Parse()
	var c point
	if _, err := fmt.Sscanf(*center, "%f,%f", &c.Latitude, &c.Longitude); err != nil {
		log.Fatalf("-center %q: want lat,lon", *center)
	}
	packages := strings.Split(*pkgs, ",")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	run := fmt.Sprintf("%04d", rand.IntN(10000))
	var wg sync.WaitGroup
	for i := range *count {
		d := &driver{
			id:     fmt.Sprintf("sim-%s-%02d", run, i+1),
			pkg:    packages[i%len(packages)],
			at:     randomPointNear(c, *radiusKm*1000),
			center: c,
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			d.run(ctx)
		}()
		time.Sleep(100 * time.Millisecond) // don't hit the gateway and OSRM all at once
	}
	log.Printf("%d drivers on the road around %v; Ctrl-C to stop", *count, c)

	go reportStats(ctx)
	if *ridesPM > 0 {
		go requestRides(ctx, run, c, packages)
	}
	wg.Wait()
	log.Printf("all drivers offline")
}

// The public OSRM server asks for no more than one request a second.
var routeLimiter = time.NewTicker(time.Second).C

var stats struct {
	online, onTrip, offers, accepted, declined atomic.Int64
	requested, requestFailed                   atomic.Int64
}

func reportStats(ctx context.Context) {
	t := time.NewTicker(15 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			log.Printf("online %d, on a trip %d; rides requested %d (%d failed); offers %d (accepted %d, declined %d)",
				stats.online.Load(), stats.onTrip.Load(), stats.requested.Load(), stats.requestFailed.Load(),
				stats.offers.Load(), stats.accepted.Load(), stats.declined.Load())
		}
	}
}

type driver struct {
	id, pkg string
	at      point
	center  point
	onTrip  atomic.Bool

	writeMu sync.Mutex
	conn    *websocket.Conn
}

// offer is the part of driver.cmd.trip_request the simulator uses.
type offer struct {
	Trip struct {
		ID     string `json:"id"`
		UserID string `json:"userID"`
		Route  struct {
			Geometry []struct {
				Coordinates []point `json:"coordinates"`
			} `json:"geometry"`
		} `json:"route"`
	} `json:"trip"`
}

// run keeps the driver online until ctx is done, reconnecting after each trip
// or a dropped connection.
func (d *driver) run(ctx context.Context) {
	for ctx.Err() == nil {
		if err := d.shift(ctx); err != nil && ctx.Err() == nil {
			log.Printf("%s: %v; reconnecting", d.id, err)
			sleep(ctx, 3*time.Second)
		}
	}
}

// shift connects and drives until the driver drops off a rider, then
// disconnects. Nothing ends a trip yet (payments will), and until then an
// assigned driver is only made available again by registering again.
func (d *driver) shift(ctx context.Context) error {
	url := "ws" + strings.TrimPrefix(*gateway, "http") +
		fmt.Sprintf("/ws/drivers?userID=%s&packageSlug=%s", d.id, d.pkg)
	conn, resp, err := websocket.DefaultDialer.DialContext(ctx, url, nil)
	if err != nil {
		if resp != nil {
			return fmt.Errorf("connect: %s", resp.Status)
		}
		return fmt.Errorf("connect: %w", err)
	}
	d.conn = conn
	d.onTrip.Store(false)
	stats.online.Add(1)
	defer func() {
		stats.online.Add(-1)
		_ = conn.Close()
		// The gateway takes the driver offline when it sees the close; give it
		// that moment before the next registration, or it could undo it.
		sleep(context.Background(), time.Second)
	}()

	accepted := make(chan *offer, 1)
	readErr := make(chan error, 1)
	go d.read(ctx, accepted, readErr)

	// Report straight away: asking OSRM for the first route can take a while
	// when the whole fleet is starting.
	d.reportPosition()
	route := d.newCruise(ctx)
	var trip *offer
	var tripLegs []*path
	report := time.NewTicker(*every)
	defer report.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-readErr:
			return err
		case trip = <-accepted:
			stats.onTrip.Add(1)
			defer stats.onTrip.Add(-1)
			var tripRoute []point
			for _, g := range trip.Trip.Route.Geometry {
				tripRoute = append(tripRoute, g.Coordinates...)
			}
			if len(tripRoute) < 2 {
				log.Printf("%s: trip %s has no route", d.id, trip.Trip.ID)
				return nil
			}
			route = d.route(ctx, d.at, tripRoute[0])
			tripLegs = []*path{newPath(tripRoute)}
		case <-report.C:
			if route.advance(*every) {
				switch {
				case len(tripLegs) > 0:
					log.Printf("%s: picked up the rider of trip %s", d.id, trip.Trip.ID)
					route, tripLegs = tripLegs[0], tripLegs[1:]
				case trip != nil:
					d.at = route.position()
					d.reportPosition()
					log.Printf("%s: dropped off trip %s", d.id, trip.Trip.ID)
					return nil
				default:
					route = d.newCruise(ctx)
				}
			}
			d.at = route.position()
			d.reportPosition()
		}
	}
}

// read answers offers until the connection fails. Once one is accepted the
// driver is busy, and anything else that arrives is ignored.
func (d *driver) read(ctx context.Context, accepted chan<- *offer, readErr chan<- error) {
	for {
		var msg struct {
			Type string          `json:"type"`
			Data json.RawMessage `json:"data"`
		}
		if err := d.conn.ReadJSON(&msg); err != nil {
			readErr <- err
			return
		}
		if msg.Type != "driver.cmd.trip_request" || d.onTrip.Load() {
			continue
		}
		var o offer
		if err := json.Unmarshal(msg.Data, &o); err != nil || o.Trip.ID == "" {
			log.Printf("%s: malformed offer", d.id)
			continue
		}
		stats.offers.Add(1)

		// A person takes a moment to decide.
		sleep(ctx, time.Duration(1000+rand.IntN(2000))*time.Millisecond)
		answer := "driver.cmd.trip_decline"
		if rand.Float64() < *acceptP {
			answer = "driver.cmd.trip_accept"
		}
		d.send(map[string]any{"type": answer, "data": map[string]any{
			"tripID": o.Trip.ID, "riderID": o.Trip.UserID, "driver": map[string]any{"id": d.id},
		}})
		if answer == "driver.cmd.trip_decline" {
			stats.declined.Add(1)
			log.Printf("%s (%s): declined trip %s", d.id, d.pkg, o.Trip.ID)
			continue
		}
		stats.accepted.Add(1)
		log.Printf("%s (%s): accepted trip %s", d.id, d.pkg, o.Trip.ID)
		d.onTrip.Store(true)
		accepted <- &o
	}
}

func (d *driver) reportPosition() {
	d.send(map[string]any{"type": "driver.cmd.location", "data": map[string]any{"location": d.at}})
}

func (d *driver) send(msg any) {
	d.writeMu.Lock()
	defer d.writeMu.Unlock()
	_ = d.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if err := d.conn.WriteJSON(msg); err != nil {
		_ = d.conn.Close() // the read loop sees it and the driver reconnects
	}
}

// newCruise is a route from where the driver is to somewhere random in the area.
func (d *driver) newCruise(ctx context.Context) *path {
	return d.route(ctx, d.at, randomPointNear(d.center, *radiusKm*1000))
}

// route asks OSRM for a driving route, falling back to a straight line if it
// can't: a simulated driver crossing a block is better than one standing still.
func (d *driver) route(ctx context.Context, from, to point) *path {
	select {
	case <-ctx.Done():
		return newPath([]point{from, to})
	case <-routeLimiter:
	}
	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	url := fmt.Sprintf("%s/route/v1/driving/%f,%f;%f,%f?overview=full&geometries=geojson",
		*osrmURL, from.Longitude, from.Latitude, to.Longitude, to.Latitude)
	req, _ := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		log.Printf("%s: OSRM: %v; driving straight", d.id, err)
		return newPath([]point{from, to})
	}
	defer resp.Body.Close()
	var body struct {
		Code   string `json:"code"`
		Routes []struct {
			Geometry struct {
				Coordinates [][2]float64 `json:"coordinates"` // [lon, lat]
			} `json:"geometry"`
		} `json:"routes"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil || body.Code != "Ok" || len(body.Routes) == 0 {
		log.Printf("%s: OSRM gave no route (%s); driving straight", d.id, body.Code)
		return newPath([]point{from, to})
	}
	pts := make([]point, len(body.Routes[0].Geometry.Coordinates))
	for i, c := range body.Routes[0].Geometry.Coordinates {
		pts[i] = point{Latitude: c[1], Longitude: c[0]}
	}
	if len(pts) < 2 {
		return newPath([]point{from, to})
	}
	return newPath(pts)
}

// path is a polyline the driver moves along at the simulated speed.
type path struct {
	pts []point
	seg int     // the segment the driver is on: pts[seg] to pts[seg+1]
	off float64 // meters into that segment
}

func newPath(pts []point) *path { return &path{pts: pts} }

// advance moves along the path for elapsed time and reports whether the end
// has been reached.
func (p *path) advance(elapsed time.Duration) bool {
	left := baseSpeed * *speed * elapsed.Seconds()
	for p.seg < len(p.pts)-1 {
		a, b := p.pts[p.seg], p.pts[p.seg+1]
		segLen := geo.DistanceMeters(a.Latitude, a.Longitude, b.Latitude, b.Longitude)
		if p.off+left < segLen {
			p.off += left
			return false
		}
		left -= segLen - p.off
		p.seg++
		p.off = 0
	}
	return true
}

// position interpolates the driver's point on its current segment. Straight
// interpolation in degrees is fine over the few meters of a road segment.
func (p *path) position() point {
	if p.seg >= len(p.pts)-1 {
		return p.pts[len(p.pts)-1]
	}
	a, b := p.pts[p.seg], p.pts[p.seg+1]
	segLen := geo.DistanceMeters(a.Latitude, a.Longitude, b.Latitude, b.Longitude)
	if segLen == 0 {
		return a
	}
	f := p.off / segLen
	return point{a.Latitude + f*(b.Latitude-a.Latitude), a.Longitude + f*(b.Longitude-a.Longitude)}
}

// randomPointNear picks a point uniformly within radius meters of c.
func randomPointNear(c point, radius float64) point {
	r := radius * math.Sqrt(rand.Float64())
	theta := rand.Float64() * 2 * math.Pi
	dLat := r * math.Cos(theta) / 111320
	dLon := r * math.Sin(theta) / (111320 * cosDeg(c.Latitude))
	return point{c.Latitude + dLat, c.Longitude + dLon}
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

func cosDeg(deg float64) float64 { return math.Cos(deg * math.Pi / 180) }
