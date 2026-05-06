package wsclient

import (
	"context"
	"time"

	"github.com/coder/websocket"
)

func (c *Client) pingLoop(conn *websocket.Conn, connCtx context.Context) {
	t := time.NewTicker(c.cfg.PingInterval)
	defer t.Stop()

	for {
		select {
		case <-t.C:
			ctx, cancel := context.WithTimeout(connCtx, c.cfg.PingTimeout)
			if err := conn.Ping(ctx); err != nil {
			}
			cancel()

		case <-connCtx.Done():
			return
		}
	}
}
