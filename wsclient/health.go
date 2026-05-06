package wsclient

import (
	"context"
	"sync/atomic"
	"time"
)

func (c *Client) healthLoop(errCh chan error, connCtx context.Context) {
	t := time.NewTicker(c.cfg.PingInterval)
	defer t.Stop()

	for {
		select {
		case <-t.C:
			if !c.Healthy() {
				now := time.Now().UnixNano()
				last := atomic.LoadInt64(&c.lastMessageAt)
				silent := c.cfg.MaxSilence > 0 && time.Duration(now-last) > c.cfg.MaxSilence
				c.recordDisconnect(&DisconnectReason{
					Time:      time.Now(),
					WasSilent: silent,
				})
				select {
				case errCh <- nil:
				default:
				}
				return
			}
		case <-connCtx.Done():
			return
		}
	}
}

func (c *Client) Healthy() bool {
	if c.Status() != StatusConnected {
		return false
	}

	now := time.Now().UnixNano()
	last := atomic.LoadInt64(&c.lastMessageAt)

	if c.cfg.MaxSilence > 0 && now-last > c.cfg.MaxSilence.Nanoseconds() {
		return false
	}

	return true
}
