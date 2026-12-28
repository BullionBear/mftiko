package kv

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

// Channel is what the store notifies on, with no payload, when a change commits.
const Channel = "mftiko_cp"

// Changed returns a channel that is closed at the next wake-up: a change was committed, or the listener has just
// (re)connected and may have missed one. Take it before reading, so that nothing falls between the two. It is a hint
// and can be lost (a dead connection takes a while to show): poll as well. The first call starts the listener.
func (c *Client) Changed() <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.listening && c.ctx.Err() == nil {
		c.listening = true
		c.wg.Add(1)
		go c.listen()
	}
	if c.bell == nil {
		c.bell = make(chan struct{})
	}
	return c.bell
}

func (c *Client) ring() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.bell != nil {
		close(c.bell)
		c.bell = nil
	}
}

// listen keeps one connection with LISTEN, outside the pools, until Close.
func (c *Client) listen() {
	defer c.wg.Done()
	backoff := c.opt.minBackoff
	for c.ctx.Err() == nil {
		heard, err := c.hear()
		if c.ctx.Err() != nil {
			return
		}
		if heard {
			backoff = c.opt.minBackoff
		}
		if c.opt.Log != nil {
			c.opt.Log.Warn().Err(err).Dur("retry", backoff).Msg("store change listener")
		}
		t := time.NewTimer(backoff)
		select {
		case <-t.C:
		case <-c.ctx.Done():
			t.Stop()
			return
		}
		backoff = min(2*backoff, c.opt.maxBackoff)
	}
}

// hear is one connection. heard: LISTEN took.
func (c *Client) hear() (heard bool, err error) {
	ctx, cancel := context.WithTimeout(c.ctx, CallTimeout)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, c.pool.Config().ConnConfig)
	if err != nil {
		return false, err
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = conn.Close(ctx)
	}()
	if _, err := conn.Exec(ctx, "LISTEN "+Channel); err != nil {
		return false, err
	}
	c.ring()
	for {
		if _, err := conn.WaitForNotification(c.ctx); err != nil {
			return true, err
		}
		c.ring()
	}
}
