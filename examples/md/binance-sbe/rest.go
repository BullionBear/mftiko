package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/BullionBear/mftiko/sdk/book"
)

// weightLimit is where this worker stops asking until the next minute. The venue allows 6000 a minute for each IP
// address, and the host's other workers share that.
const weightLimit = 4000

// rest gets the depth snapshots: /api/v3/depth, which needs no key and is not sent one.
type rest struct {
	base  string
	depth int
	hc    *http.Client
	slots chan struct{} // requests at one time

	mu    sync.Mutex
	until time.Time // no request before this
}

func newREST(base string, depth int) *rest {
	return &rest{base: base, depth: depth, hc: &http.Client{Timeout: 10 * time.Second}, slots: make(chan struct{}, 4)}
}

type snapshot struct {
	last       int64 // lastUpdateId
	bids, asks []book.Level
}

func (r *rest) get(ctx context.Context, symbol string) (*snapshot, error) {
	select {
	case r.slots <- struct{}{}:
		defer func() { <-r.slots }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	r.mu.Lock()
	wait := time.Until(r.until)
	r.mu.Unlock()
	if !sleep(ctx, wait) {
		return nil, ctx.Err()
	}
	u := r.base + "/api/v3/depth?" + url.Values{"symbol": {symbol}, "limit": {strconv.Itoa(r.depth)}}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := r.hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	r.pace(resp, time.Now())
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("depth %s: %s: %.200s", symbol, resp.Status, body)
	}
	var v struct {
		Last *int64      `json:"lastUpdateId"`
		Bids [][2]string `json:"bids"`
		Asks [][2]string `json:"asks"`
	}
	if err := json.Unmarshal(body, &v); err != nil {
		return nil, fmt.Errorf("depth %s: %w", symbol, err)
	}
	if v.Last == nil {
		return nil, fmt.Errorf("depth %s: no lastUpdateId", symbol)
	}
	s := &snapshot{last: *v.Last}
	if s.bids, err = parseLevels(v.Bids); err == nil {
		s.asks, err = parseLevels(v.Asks)
	}
	if err != nil {
		return nil, fmt.Errorf("depth %s: %w", symbol, err)
	}
	return s, nil
}

// pace reads what the venue says about its limits: 429 and 418 name a time to stay away, and going on regardless gets
// the address banned.
func (r *rest) pace(resp *http.Response, now time.Time) {
	var until time.Time
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusTeapot {
		s, err := strconv.Atoi(resp.Header.Get("Retry-After"))
		if err != nil || s < 1 {
			s = 60
		}
		until = now.Add(time.Duration(s) * time.Second)
	} else if used, err := strconv.Atoi(resp.Header.Get("X-MBX-USED-WEIGHT-1M")); err == nil && used >= weightLimit {
		until = now.Truncate(time.Minute).Add(time.Minute)
	}
	r.mu.Lock()
	if until.After(r.until) {
		r.until = until
	}
	r.mu.Unlock()
}

func parseLevels(in [][2]string) ([]book.Level, error) {
	out := make([]book.Level, len(in))
	for i, l := range in {
		px, err := strconv.ParseFloat(l[0], 64)
		qty, err2 := strconv.ParseFloat(l[1], 64)
		if err := errors.Join(err, err2); err != nil {
			return nil, err
		}
		out[i] = book.Level{Price: px, Size: qty}
	}
	return out, nil
}

// sleep reports false when ctx ended first.
func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
