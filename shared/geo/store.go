// Package geo is the live index of online drivers in Redis, shared by the
// location consumer (which writes positions) and the driver service (which
// registers drivers and matches them). Keeping every key and command in one
// place means the two can't disagree about the layout:
//
//	driver:<id>             hash: name, profilePicture, carPlate, packageSlug
//	drivers:geo:<package>   geo set: position of each online driver
//	drivers:last_seen       sorted set: unix time of each driver's last report
//	drivers:claimed         set: drivers holding an offer or a trip
package geo

import (
	"context"
	"flagdown/shared/contracts"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// Packages are the ride packages, each with its own geo set: GEOSEARCH can't
// filter members by an attribute, so the package is the key.
var Packages = []string{"sedan", "suv", "van", "luxury"}

const (
	lastSeenKey = "drivers:last_seen"
	claimedKey  = "drivers:claimed"
)

func positionsKey(pkg string) string { return "drivers:geo:" + pkg }
func driverKey(id string) string     { return "driver:" + id }

type Identity struct {
	ID             string
	Name           string
	ProfilePicture string
	CarPlate       string
	PackageSlug    string
}

type Nearby struct {
	Identity
	Latitude, Longitude, DistanceMeters float64
}

type Store struct {
	rdb redis.UniversalClient
}

func NewStore(rdb redis.UniversalClient) *Store {
	return &Store{rdb: rdb}
}

// Register brings a driver online. A reconnecting driver starts unclaimed.
func (s *Store) Register(ctx context.Context, d Identity) error {
	_, err := s.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.HSet(ctx, driverKey(d.ID), map[string]any{
			"name": d.Name, "profilePicture": d.ProfilePicture, "carPlate": d.CarPlate, "packageSlug": d.PackageSlug,
		})
		p.SRem(ctx, claimedKey, d.ID)
		return nil
	})
	return err
}

// Unregister takes a driver offline everywhere. Doing it twice is harmless.
func (s *Store) Unregister(ctx context.Context, id string) error {
	_, err := s.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Del(ctx, driverKey(id))
		for _, pkg := range Packages {
			p.ZRem(ctx, positionsKey(pkg), id)
		}
		p.ZRem(ctx, lastSeenKey, id)
		p.SRem(ctx, claimedKey, id)
		return nil
	})
	return err
}

// recordPosition only writes a position for a driver who is still registered,
// atomically: a report still in the stream when a driver disconnects must not
// put them back on the map.
var recordPosition = redis.NewScript(`
if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
redis.call('GEOADD', KEYS[2], ARGV[1], ARGV[2], ARGV[3])
redis.call('ZADD', KEYS[3], ARGV[4], ARGV[3])
return 1
`)

// RecordPosition stores a driver's latest position. It's idempotent: GEOADD
// overwrites, so replaying a stream after a crash leaves the same index. It
// reports false when the driver isn't registered and nothing was written.
func (s *Store) RecordPosition(ctx context.Context, p contracts.DriverPosition) (bool, error) {
	written, err := recordPosition.Run(ctx, s.rdb,
		[]string{driverKey(p.DriverID), positionsKey(p.PackageSlug), lastSeenKey},
		p.Longitude, p.Latitude, p.DriverID, p.At.Unix(),
	).Int()
	if err != nil {
		return false, fmt.Errorf("record position for %s: %w", p.DriverID, err)
	}
	return written == 1, nil
}

// Sweep removes drivers who haven't reported since cutoff from the map. Geo
// sets have no per-member expiry, so without this a driver whose app died
// would stay matchable forever. They stay registered: their next report puts
// them back.
func (s *Store) Sweep(ctx context.Context, cutoff time.Time) ([]string, error) {
	stale, err := s.rdb.ZRangeByScore(ctx, lastSeenKey, &redis.ZRangeBy{
		Min: "-inf", Max: fmt.Sprint(cutoff.Unix() - 1),
	}).Result()
	if err != nil || len(stale) == 0 {
		return nil, err
	}
	members := make([]any, len(stale))
	for i, id := range stale {
		members[i] = id
	}
	_, err = s.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		for _, pkg := range Packages {
			p.ZRem(ctx, positionsKey(pkg), members...)
		}
		p.ZRem(ctx, lastSeenKey, members...)
		return nil
	})
	return stale, err
}

// Nearest returns unclaimed drivers of the package within radiusMeters,
// closest first, at most limit of them.
func (s *Store) Nearest(ctx context.Context, pkg string, lat, lon, radiusMeters float64, limit int) ([]Nearby, error) {
	// Ask for more than limit: some of the closest may be claimed.
	found, err := s.rdb.GeoSearchLocation(ctx, positionsKey(pkg), &redis.GeoSearchLocationQuery{
		GeoSearchQuery: redis.GeoSearchQuery{
			Longitude: lon, Latitude: lat,
			Radius: radiusMeters, RadiusUnit: "m",
			Sort: "ASC", Count: limit * 3,
		},
		WithCoord: true, WithDist: true,
	}).Result()
	if err != nil || len(found) == 0 {
		return nil, err
	}

	ids := make([]any, len(found))
	for i, f := range found {
		ids[i] = f.Name
	}
	claimed, err := s.rdb.SMIsMember(ctx, claimedKey, ids...).Result()
	if err != nil {
		return nil, err
	}

	idents := make([]*redis.MapStringStringCmd, len(found))
	_, err = s.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		for i, f := range found {
			idents[i] = p.HGetAll(ctx, driverKey(f.Name))
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	var nearby []Nearby
	for i, f := range found {
		h := idents[i].Val()
		if claimed[i] || len(h) == 0 { // claimed, or gone since the search
			continue
		}
		nearby = append(nearby, Nearby{
			Identity: Identity{
				ID: f.Name, Name: h["name"], ProfilePicture: h["profilePicture"],
				CarPlate: h["carPlate"], PackageSlug: h["packageSlug"],
			},
			Latitude: f.Latitude, Longitude: f.Longitude, DistanceMeters: f.Dist,
		})
		if len(nearby) == limit {
			break
		}
	}
	return nearby, nil
}

// claim adds the driver to the claimed set only if they're registered.
// SADD returns 1 to exactly one caller, which is what makes a claim
// exclusive across every replica of the driver service.
var claim = redis.NewScript(`
if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
return redis.call('SADD', KEYS[2], ARGV[1])
`)

// Claim takes a driver for one offer. It reports false if they're offline or
// someone else holds them.
func (s *Store) Claim(ctx context.Context, id string) (bool, error) {
	won, err := claim.Run(ctx, s.rdb, []string{driverKey(id), claimedKey}, id).Int()
	if err != nil {
		return false, fmt.Errorf("claim %s: %w", id, err)
	}
	return won == 1, nil
}

func (s *Store) Release(ctx context.Context, id string) error {
	return s.rdb.SRem(ctx, claimedKey, id).Err()
}
