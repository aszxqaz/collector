package wsclient

func (c *Client) transition(next Status) {
	c.mu.Lock()
	if c.status == StatusClosed {
		c.mu.Unlock()
		return
	}

	prev := c.status
	if prev == next {
		c.mu.Unlock()
		return
	}

	c.status = next
	c.mu.Unlock()

	select {
	case c.statusCh <- next:
	default:
	}

	c.hooksMu.RLock()
	for _, h := range c.stateHooks {
		h(prev, next, c.LastDisconnect())
	}
	c.hooksMu.RUnlock()
}

func (c *Client) recordDisconnect(dr *DisconnectReason) {
	c.drMu.Lock()
	c.lastDisconnect = dr
	c.drMu.Unlock()
}
