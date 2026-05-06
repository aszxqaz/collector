package wsclient

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

func (c *Client) run() {
	for {
		if c.ctx.Err() != nil || c.Status() == StatusClosed {
			return
		}

		c.transition(StatusConnecting)

		dialCtx, dialCancel := context.WithTimeout(c.ctx, 10*time.Second)
		conn, _, err := websocket.Dial(dialCtx, c.cfg.URL, nil)
		dialCancel()

		if err != nil {
			c.recordDisconnect(&DisconnectReason{
				Time:       time.Now(),
				Err:        err,
				WasNetwork: true,
			})
			c.transition(StatusReconnecting)
			if interruptibleSleep(c.ctx, c.cfg.ReconnectDelay) {
				return
			}
			continue
		}

		id := atomic.AddUint64(&c.connID, 1)

		c.mu.Lock()
		c.conn = conn
		c.mu.Unlock()

		atomic.StoreInt64(&c.lastMessageAt, time.Now().UnixNano())

		c.transition(StatusConnected)

		connCtx, stopConn := context.WithCancel(c.ctx)

		errCh := make(chan error, 2)
		var wg sync.WaitGroup
		wg.Add(1)

		go func() {
			defer wg.Done()
			c.writeLoop(conn, id, connCtx)
		}()

		if err := c.subMgr.Replay(func(msg []byte) error {
			return c.enqueueWrite(id, func(ctx context.Context, conn *websocket.Conn) error {
				return conn.Write(ctx, websocket.MessageText, msg)
			})
		}); err != nil {
			c.recordDisconnect(&DisconnectReason{
				Time: time.Now(),
				Err:  err,
			})
			stopConn()
			wg.Wait()
			c.mu.Lock()
			if c.conn != nil {
				c.conn.Close(websocket.StatusInternalError, "")
				c.conn = nil
			}
			c.mu.Unlock()
			c.transition(StatusDisconnected)
			c.transition(StatusReconnecting)
			if interruptibleSleep(c.ctx, c.cfg.ReconnectDelay) {
				return
			}
			continue
		}

		wg.Add(3)
		go func() {
			defer wg.Done()
			c.readLoop(conn, errCh, connCtx)
		}()
		go func() {
			defer wg.Done()
			c.pingLoop(conn, connCtx)
		}()
		go func() {
			defer wg.Done()
			c.healthLoop(errCh, connCtx)
		}()

		select {
		case <-c.ctx.Done():
			stopConn()
			wg.Wait()
			return
		case <-errCh:
			stopConn()
			wg.Wait()
		}

		c.mu.Lock()
		if c.conn != nil {
			c.conn.Close(websocket.StatusInternalError, "")
			c.conn = nil
		}
		c.mu.Unlock()

		c.transition(StatusDisconnected)
		c.transition(StatusReconnecting)

		if interruptibleSleep(c.ctx, c.cfg.ReconnectDelay) {
			return
		}
	}
}

func interruptibleSleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		select {
		case <-ctx.Done():
			return true
		default:
			return false
		}
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return true
	case <-t.C:
		return false
	}
}
