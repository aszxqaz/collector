package wsclient

import "errors"

var (
	ErrClosed            = errors.New("wsclient: client closed")
	ErrNotConnected      = errors.New("wsclient: not connected")
	ErrStaleConnection   = errors.New("wsclient: stale connection")
	ErrWriteDropped      = errors.New("wsclient: write dropped for newer write")
	ErrConnectionClosed  = errors.New("wsclient: connection closed")
	ErrWriteBufferFull   = errors.New("wsclient: write buffer full")
)
