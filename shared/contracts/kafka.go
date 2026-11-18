package contracts

import "time"

// DriverLocationsTopic carries every driver position report. Records are keyed
// by driver ID, so one driver's positions land on one partition and stay in
// order; ordering across drivers doesn't matter.
const DriverLocationsTopic = "driver.locations"

// DriverPosition is one record on DriverLocationsTopic.
type DriverPosition struct {
	DriverID    string    `json:"driverID"`
	PackageSlug string    `json:"packageSlug"`
	Latitude    float64   `json:"latitude"`
	Longitude   float64   `json:"longitude"`
	At          time.Time `json:"at"`
}
