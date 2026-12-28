// Command go is an MD worker written with sdk/md: the author's part is this file. It serves trade.* and
// orderbook_delta.* from a synthetic venue, as examples/md/python does without a library. For a real venue replace
// venue and its connection.
//
//	params (optional): {"base": 100, "interval_ms": 20}
//
// SIGUSR1 drops the connection to the venue, so that the conformance suite can check a reconnect:
//
//	go build -o /tmp/md-go ./examples/md/go
//	go run ./cmd/mftiko-conformance -plane md -disrupt 'kill -USR1 $WORKER_PID' -- /tmp/md-go
package main

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	commonv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/common/v1"
	mdv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/md/v1"
	"github.com/BullionBear/mftiko/sdk/book"
	"github.com/BullionBear/mftiko/sdk/md"
)

func main() {
	os.Exit(md.Main(md.Config{Name: "md-go-example", Release: "v1", Open: open}))
}

type source struct {
	Base       float64 `json:"base"`
	IntervalMs int     `json:"interval_ms"`
	drop       chan os.Signal
}

func open(_ context.Context, in md.Init) (md.Source, error) {
	s := &source{Base: 100, IntervalMs: 20, drop: make(chan os.Signal, 1)}
	if len(in.Params) > 0 {
		if err := json.Unmarshal(in.Params, s); err != nil {
			return nil, errors.New("params: want {\"base\": number, \"interval_ms\": integer}")
		}
	}
	if s.IntervalMs < 1 || s.Base <= 1 {
		return nil, errors.New("params: base has to be above 1, and interval_ms at least 1")
	}
	signal.Notify(s.drop, syscall.SIGUSR1)
	return s, nil
}

func (s *source) Accept(f md.Feed) error {
	switch f.Topic {
	case "trade", md.TopicBook:
		return nil
	}
	return errors.New("unsupported")
}

func (s *source) Run(ctx context.Context, w *md.Worker) error {
	return w.Keep(ctx, func(ctx context.Context, l *md.Link) error { return s.connect(ctx, w, l) })
}

// connect is one connection to the venue. A real one dials here, and calls Up once that worked.
func (s *source) connect(ctx context.Context, w *md.Worker, l *md.Link) error {
	l.Up()
	v := &venue{base: s.Base}
	books := map[string]*md.Book{}
	var feeds []md.Feed
	subscribe := func() {
		feeds = w.Feeds()
		for _, f := range feeds {
			if f.Topic == md.TopicBook && books[f.Ticker] == nil {
				b, err := l.Book(f)
				if err != nil {
					l.Refuse(f, "the instrument has no price tick")
					continue
				}
				books[f.Ticker] = b
			}
		}
		l.Subscribed(feeds...) // a real venue: when it acknowledges the subscription
	}
	subscribe()
	tick := time.NewTicker(time.Duration(s.IntervalMs) * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-s.drop:
			return errors.New("dropped by SIGUSR1")
		case <-w.Changed():
			subscribe()
		case <-tick.C:
			now := time.Now().UnixNano()
			for _, f := range feeds {
				if f.Topic == "trade" {
					l.Send(f, md.Event(v.trade(now)))
					continue
				}
				b := books[f.Ticker]
				switch {
				case b == nil:
				case !b.Synced():
					b.Reset(now, v.levels(-1), v.levels(1))
				case rand.IntN(2) == 0:
					b.Apply(now, v.change(-1), nil)
				default:
					b.Apply(now, nil, v.change(1))
				}
			}
		}
	}
}

// venue makes up a market around base.
type venue struct {
	base float64
	id   int
}

func (v *venue) price(ticks int) float64 { return float64(int(v.base*100)+ticks) / 100 }

func (v *venue) trade(now int64) *mdv1.Trade {
	v.id++
	return &mdv1.Trade{
		Meta: &mdv1.Meta{ExchTsNs: now}, TradeId: strconv.Itoa(v.id),
		Price: v.price(rand.IntN(11) - 5), Qty: float64(rand.IntN(9)+1) / 10, Side: commonv1.Side_SIDE_BUY,
	}
}

func (v *venue) levels(side int) []book.Level {
	var out []book.Level
	for i := 1; i <= 10; i++ {
		out = append(out, book.Level{Price: v.price(side * i), Size: float64(i)})
	}
	return out
}

// change is one level of the outer half set to a new quantity, or deleted.
func (v *venue) change(side int) []book.Level {
	return []book.Level{{Price: v.price(side * (rand.IntN(10) + 5)), Size: float64(rand.IntN(5))}}
}
