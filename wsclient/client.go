package wsclient

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

type writeReq struct {
	connID uint64
	fn     func(context.Context, *websocket.Conn) error
	done   chan error
}

type Client struct {
	cfg Config

	ctx    context.Context
	cancel context.CancelFunc

	mu     sync.RWMutex
	status Status
	conn   *websocket.Conn
	connID uint64

	statusCh  chan Status
	messageCh chan []byte
	writeCh   chan writeReq

	lastMessageAt int64

	hooksMu    sync.RWMutex
	stateHooks []OnStateChangeHook

	drMu           sync.RWMutex
	lastDisconnect *DisconnectReason

	closeOnce sync.Once

	started atomic.Bool
	runWg   sync.WaitGroup

	subMgr *SubscriptionManager
}

func New(cfg Config) (*Client, error) {
	if cfg.URL == "" {
		return nil, errors.New("url required")
	}
	if err := validateConfig(cfg); err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())

	now := time.Now().UnixNano()

	return &Client{
		cfg:           cfg,
		ctx:           ctx,
		cancel:        cancel,
		status:        StatusDisconnected,
		statusCh:      make(chan Status, cfg.StatusBuffer),
		messageCh:     make(chan []byte, cfg.MessageBuffer),
		writeCh:       make(chan writeReq, cfg.WriteBuffer),
		lastMessageAt: now,
		subMgr:        newSubscriptionManager(),
	}, nil
}

func (c *Client) Start() {
	if c.started.Swap(true) {
		return
	}
	c.runWg.Add(1)
	go func() {
		defer c.runWg.Done()
		c.run()
	}()
}

func (c *Client) Close() {
	c.recordDisconnect(&DisconnectReason{
		Time:      time.Now(),
		WasClient: true,
	})
	c.transition(StatusClosed)
	c.cancel()

	c.mu.Lock()
	if c.conn != nil {
		c.conn.Close(websocket.StatusNormalClosure, "")
		c.conn = nil
	}
	c.mu.Unlock()

	if c.started.Load() {
		c.runWg.Wait()
	}

	c.closeOnce.Do(func() {
		close(c.statusCh)
		close(c.messageCh)
	})
}

func (c *Client) Status() Status {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.status
}

func (c *Client) StatusChanges() <-chan Status {
	return c.statusCh
}

func (c *Client) Messages() <-chan []byte {
	return c.messageCh
}

func (c *Client) AddOnStateChangeHook(h OnStateChangeHook) {
	if h == nil {
		return
	}
	c.hooksMu.Lock()
	c.stateHooks = append(c.stateHooks, h)
	c.hooksMu.Unlock()
}

func (c *Client) LastDisconnect() *DisconnectReason {
	c.drMu.RLock()
	defer c.drMu.RUnlock()

	if c.lastDisconnect == nil {
		return nil
	}

	cp := *c.lastDisconnect
	return &cp
}

func (c *Client) Subscribe(key string, msg []byte) error {
	c.mu.RLock()
	if c.status == StatusClosed {
		c.mu.RUnlock()
		return ErrClosed
	}
	connected := c.status == StatusConnected
	id := c.connID
	c.mu.RUnlock()

	added := c.subMgr.Add(key, msg)
	if !added {
		return nil
	}

	if connected {
		return c.enqueueWrite(id, func(ctx context.Context, conn *websocket.Conn) error {
			return conn.Write(ctx, websocket.MessageText, msg)
		})
	}

	return nil
}

func (c *Client) Unsubscribe(key string, msg []byte) error {
	c.subMgr.Remove(key)

	c.mu.RLock()
	if c.status == StatusClosed {
		c.mu.RUnlock()
		return ErrClosed
	}
	if c.status != StatusConnected {
		c.mu.RUnlock()
		return nil
	}
	id := c.connID
	c.mu.RUnlock()

	return c.enqueueWrite(id, func(ctx context.Context, conn *websocket.Conn) error {
		return conn.Write(ctx, websocket.MessageText, msg)
	})
}
