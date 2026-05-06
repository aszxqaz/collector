package wsclient

import (
	"context"
	"encoding/json"

	"github.com/coder/websocket"
)

func notifyWriteDone(req writeReq, err error) {
	if req.done == nil {
		return
	}
	select {
	case req.done <- err:
	default:
	}
}

func (c *Client) flushWriteQueue(err error) {
	for {
		select {
		case req := <-c.writeCh:
			notifyWriteDone(req, err)
		default:
			return
		}
	}
}

func (c *Client) writeLoop(conn *websocket.Conn, id uint64, connCtx context.Context) {
	for {
		select {
		case req := <-c.writeCh:
			if req.connID != id {
				notifyWriteDone(req, ErrStaleConnection)
				continue
			}

			ctx, cancel := context.WithTimeout(connCtx, c.cfg.WriteTimeout)
			werr := req.fn(ctx, conn)
			cancel()

			notifyWriteDone(req, werr)

		case <-connCtx.Done():
			c.flushWriteQueue(ErrConnectionClosed)
			return
		}
	}
}

func (c *Client) enqueueWrite(connID uint64, fn func(context.Context, *websocket.Conn) error) error {
	req := writeReq{
		connID: connID,
		done:   make(chan error, 1),
		fn:     fn,
	}

	select {
	case c.writeCh <- req:
	case <-c.ctx.Done():
		return c.ctx.Err()
	default:
		if !c.cfg.OverwriteWrites {
			return ErrWriteBufferFull
		}
		select {
		case old := <-c.writeCh:
			notifyWriteDone(old, ErrWriteDropped)
		default:
		}
		select {
		case c.writeCh <- req:
		case <-c.ctx.Done():
			return c.ctx.Err()
		}
	}

	select {
	case err := <-req.done:
		return err
	case <-c.ctx.Done():
		return c.ctx.Err()
	}
}

func (c *Client) WriteJSON(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}

	c.mu.RLock()
	if c.status != StatusConnected {
		c.mu.RUnlock()
		return ErrNotConnected
	}
	id := c.connID
	c.mu.RUnlock()

	return c.enqueueWrite(id, func(ctx context.Context, conn *websocket.Conn) error {
		return conn.Write(ctx, websocket.MessageText, b)
	})
}
