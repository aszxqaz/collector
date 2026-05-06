package wsclient

import "time"

type DisconnectReason struct {
	Time time.Time
	Err  error

	WasClient  bool
	WasSilent  bool
	WasNetwork bool
}
