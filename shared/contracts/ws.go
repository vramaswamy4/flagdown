package contracts

import "encoding/json"

// WSMessage is the message structure for the WebSocket.
type WSMessage struct {
	Type string `json:"type"`
	Data any    `json:"data"`
}

type WSDriverMessage struct {
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

// OpsDrivers is the ops map's socket message: every driver heard from in the
// last 30 seconds.
const OpsDrivers = "ops.drivers"
