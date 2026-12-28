package kv

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

// Candidate is a process that wants the lease of an instance (E25-D007).
type Candidate struct {
	Inst   string        // the instance; for an agent also the name of its role
	Token  string        // random, this process's own: whoever has it is the holder
	Who    string        // the process, for people, such as host:pid
	Record string        // a key that is deleted when the lease ends, however it ends
	TTL    time.Duration // how long the lease lasts without a renewal
}

// Lease is the answer to a Campaign. Epoch is 0 when another process holds it.
type Lease struct {
	Epoch int64
	Who   string        // the holder
	Left  time.Duration // how long the holder has, unless it renews
}

// Campaign takes the lease if it is free, with the epoch one higher than its last. It does not wait. Asked again with
// the same token while it is held, it gives the same epoch: ask again after an error.
func (c *Client) Campaign(ctx context.Context, cand Candidate) (Lease, error) {
	var out Lease
	err := c.call(ctx, c.lease, func(ctx context.Context, q Querier) error {
		rows, err := q.Query(ctx, `SELECT coalesce(r_epoch, 0), coalesce(r_who, ''), coalesce(r_left_ms, 0) FROM cp.campaign($1, $2, $3, $4, $5)`,
			cand.Inst, cand.Token, cand.Who, cand.Record, cand.TTL.Milliseconds())
		if err != nil {
			return err
		}
		type row struct {
			Epoch  int64
			Who    string
			LeftMs int64
		}
		r, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[row])
		out = Lease{Epoch: r.Epoch, Who: r.Who, Left: time.Duration(r.LeftMs) * time.Millisecond}
		return err
	})
	if err != nil {
		return Lease{}, wrap("campaign for "+cand.Inst, err)
	}
	return out, nil
}

// Renew makes the lease last TTL from now. False means that Token does not hold it any more.
func (c *Client) Renew(ctx context.Context, cand Candidate) (bool, error) {
	var held bool
	err := c.call(ctx, c.lease, func(ctx context.Context, q Querier) error {
		rows, err := q.Query(ctx, `SELECT cp.renew($1, $2, $3)`, cand.Inst, cand.Token, cand.TTL.Milliseconds())
		if err != nil {
			return err
		}
		held, err = pgx.CollectExactlyOneRow(rows, pgx.RowTo[bool])
		return err
	})
	if err != nil {
		return false, wrap("renew "+cand.Inst, err)
	}
	return held, nil
}

// Resign ends the lease at once, with its record, if Token holds it.
func (c *Client) Resign(ctx context.Context, cand Candidate) error {
	err := c.call(ctx, c.lease, func(ctx context.Context, q Querier) error {
		rows, err := q.Query(ctx, `SELECT cp.resign($1, $2)`, cand.Inst, cand.Token)
		if err != nil {
			return err
		}
		rows.Close()
		return rows.Err()
	})
	if err != nil {
		return wrap("resign "+cand.Inst, err)
	}
	return nil
}
