package main

import (
	"context"
	"encoding/json"
	"errors"
	"flagdown/shared/contracts"
	"flagdown/shared/geo"
	"log"
	"sort"
	"sync"
	"time"

	"github.com/mmcloughlin/geohash"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	nearbyRadiusMeters = 5000
	nearbyLimit        = 20
	// The location consumer takes a driver off the index after the same
	// silence, so the rider's map and the matcher agree on who is around.
	nearbyStaleAfter = 30 * time.Second
	nearbyEvery      = 2 * time.Second
)

// nearby keeps the latest position of every driver on the location stream and
// pushes each rider connected to this gateway the drivers around them.
//
// Every gateway replica reads the whole stream, not a share of it: a rider can
// be connected to any replica and the drivers near them can be on any
// partition. So it reads the partitions directly instead of joining a
// consumer group, which would split them between replicas.
type nearby struct {
	mu      sync.Mutex
	drivers map[string]contracts.DriverPosition
	riders  map[string]rider
}

type rider struct {
	cl       *client
	lat, lon float64
}

type coordinate struct {
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
}

// nearbyDriver is what a rider sees of a driver who isn't theirs: where the
// car is, not who drives it.
type nearbyDriver struct {
	ID          string     `json:"id"`
	Location    coordinate `json:"location"`
	Geohash     string     `json:"geohash"`
	PackageSlug string     `json:"packageSlug"`
}

func toNearbyDriver(p contracts.DriverPosition) nearbyDriver {
	return nearbyDriver{
		ID:          p.DriverID,
		Location:    coordinate{p.Latitude, p.Longitude},
		Geohash:     geohash.EncodeWithPrecision(p.Latitude, p.Longitude, 7),
		PackageSlug: p.PackageSlug,
	}
}

func newNearby() *nearby {
	return &nearby{drivers: make(map[string]contracts.DriverPosition), riders: make(map[string]rider)}
}

// observe records a position unless a later one for the driver is already
// known. One driver's positions share a partition, so they arrive in order;
// the check only matters if a record is ever replayed.
func (n *nearby) observe(p contracts.DriverPosition) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if prev, ok := n.drivers[p.DriverID]; ok && prev.At.After(p.At) {
		return
	}
	n.drivers[p.DriverID] = p
}

// setRider records where the rider on cl is.
func (n *nearby) setRider(userID string, cl *client, lat, lon float64) {
	n.mu.Lock()
	n.riders[userID] = rider{cl: cl, lat: lat, lon: lon}
	n.mu.Unlock()
}

// removeRider forgets the rider, unless a newer socket of theirs has taken over.
func (n *nearby) removeRider(userID string, cl *client) {
	n.mu.Lock()
	if n.riders[userID].cl == cl {
		delete(n.riders, userID)
	}
	n.mu.Unlock()
}

// snapshot drops drivers not heard from since before now-nearbyStaleAfter and
// returns, for each rider, the nearest drivers within the radius.
func (n *nearby) snapshot(now time.Time) map[*client][]nearbyDriver {
	n.mu.Lock()
	defer n.mu.Unlock()

	cutoff := now.Add(-nearbyStaleAfter)
	for id, p := range n.drivers {
		if p.At.Before(cutoff) {
			delete(n.drivers, id)
		}
	}

	// Every rider against every driver: fine for a demo fleet. A large one
	// would bucket drivers by geohash cell first.
	out := make(map[*client][]nearbyDriver, len(n.riders))
	for _, r := range n.riders {
		type found struct {
			d        nearbyDriver
			distance float64
		}
		var near []found
		for _, p := range n.drivers {
			dist := geo.DistanceMeters(r.lat, r.lon, p.Latitude, p.Longitude)
			if dist > nearbyRadiusMeters {
				continue
			}
			near = append(near, found{toNearbyDriver(p), dist})
		}
		sort.Slice(near, func(i, j int) bool { return near[i].distance < near[j].distance })
		if len(near) > nearbyLimit {
			near = near[:nearbyLimit]
		}
		drivers := make([]nearbyDriver, len(near)) // [] rather than null when there are none
		for i, f := range near {
			drivers[i] = f.d
		}
		out[r.cl] = drivers
	}
	return out
}

// push sends every rider their nearby drivers each interval until ctx is done.
// It sends even when nothing changed, which is how a driver who left
// disappears from the map.
func (n *nearby) push(ctx context.Context, every time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			for cl, drivers := range n.snapshot(now) {
				// A failed write means the socket is going; its handler cleans up.
				_ = cl.write(contracts.WSMessage{Type: contracts.DriverCmdLocation, Data: drivers})
			}
		}
	}
}

// follow reads the location stream into n until ctx is done or the client
// closes. The client starts at the end of each partition: a rider's map wants
// where drivers are now, and within a few seconds every online driver has
// reported again.
func (n *nearby) follow(ctx context.Context, cl *kgo.Client) {
	for {
		fetches := cl.PollFetches(ctx)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			if !errors.Is(err, context.Canceled) {
				log.Printf("nearby drivers: fetch %s/%d: %v", topic, partition, err)
			}
		})
		fetches.EachRecord(func(r *kgo.Record) {
			var p contracts.DriverPosition
			if err := json.Unmarshal(r.Value, &p); err != nil || p.DriverID == "" {
				return
			}
			n.observe(p)
		})
	}
}
