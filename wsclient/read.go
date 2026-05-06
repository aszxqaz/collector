package wsclient

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

func (c *Client) readLoop(conn *websocket.Conn, errCh chan error, connCtx context.Context) {
	for {
		readCtx, cancel := context.WithTimeout(connCtx, c.cfg.PingInterval+c.cfg.PingTimeout)
		typ, msg, err := conn.Read(readCtx)
		cancel()

		if err != nil {
			select {
			case errCh <- err:
			default:
			}
			return
		}

		atomic.StoreInt64(&c.lastMessageAt, time.Now().UnixNano())

		if typ != websocket.MessageText && typ != websocket.MessageBinary {
			continue
		}

		if c.cfg.MessageFilter != nil && !c.cfg.MessageFilter(msg) {
			continue
		}

		if !c.deliverMessage(msg, connCtx) {
			return
		}
	}
}

func (c *Client) deliverMessage(msg []byte, connCtx context.Context) bool {
	select {
	case <-connCtx.Done():
		return false
	default:
	}

	select {
	case <-connCtx.Done():
		return false
	case c.messageCh <- msg:
		return true
	default:
		if !c.cfg.OverwriteMessages {
			return true
		}
		select {
		case <-connCtx.Done():
			return false
		case <-c.messageCh:
		default:
		}
		select {
		case <-connCtx.Done():
			return false
		case c.messageCh <- msg:
			return true
		}
	}
}
