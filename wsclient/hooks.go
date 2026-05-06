package wsclient

// OnStateChangeHook is invoked after each status change. Callbacks must not block
// for long and should avoid calling back into the same Client in ways that can
// deadlock with transition (e.g. waiting on another goroutine that waits on state).
type OnStateChangeHook func(prev, next Status, reason *DisconnectReason)
