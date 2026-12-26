package conformance

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/rs/zerolog"
	"google.golang.org/protobuf/proto"

	symv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/sym/v1"
	"github.com/BullionBear/mftiko/contract/symbol"
	"github.com/BullionBear/mftiko/internal/platform/conform"
	"github.com/BullionBear/mftiko/internal/platform/natsx"
	"github.com/BullionBear/mftiko/internal/sym"
	"github.com/BullionBear/mftiko/internal/sym/symnats"
)

// symTable is SYM's store in memory, behind the real service: queries, pages, errors and change notices are the
// ones a deployment gives.
type symTable struct {
	nc *natsx.Conn

	mu   sync.Mutex
	rows map[string]*symbol.Info // by UniversalTicker
	revs map[[2]string]int64
}

// startSYM serves the tickers of feeds, and rows when it is given.
func startSYM(ctx context.Context, n *conform.NATS, feeds []string, rows []symbol.Info) (*symTable, error) {
	nc, err := natsx.Connect(n.URL(), natsx.Options{Name: "conformance-sym", CredsFile: n.File(n.Manifest.Sym[0].Creds)})
	if err != nil {
		return nil, err
	}
	t := &symTable{nc: nc, rows: map[string]*symbol.Info{}, revs: map[[2]string]int64{}}
	for i := range rows {
		t.rows[rows[i].Ticker.String()] = &rows[i]
	}
	for _, f := range feeds {
		_, ticker, _ := strings.Cut(f, ".")
		if t.rows[ticker] != nil {
			continue
		}
		u, err := symbol.Parse(ticker)
		if err != nil {
			nc.Close()
			return nil, fmt.Errorf("conformance: feed %q: %w", f, err)
		}
		row := &symbol.Info{
			UID: uint32(1001 + len(t.rows)), Ticker: u, ExchTicker: u.Symbol, Status: symbol.Tradable,
			Filters: symbol.Filters{symbol.PriceTick: 0.01},
		}
		if u.Category != symbol.Spot {
			row.ContractSize = 1
		}
		t.rows[ticker] = row
	}
	for _, r := range t.rows {
		t.revs[[2]string{r.Ticker.Venue, string(r.Ticker.Category)}] = 1
	}
	if _, err := symnats.Serve(ctx, nc, sym.NewService(t, nil, zerolog.Nop()), zerolog.Nop()); err != nil {
		nc.Close()
		return nil, err
	}
	return t, nc.Flush()
}

func (t *symTable) uid(ticker string) uint32 {
	t.mu.Lock()
	defer t.mu.Unlock()
	if r := t.rows[ticker]; r != nil {
		return r.UID
	}
	return 0
}

// change edits one row, advances its table's revision and publishes the notice (E04-D057).
func (t *symTable) change(ticker string, edit func(*symbol.Info)) error {
	t.mu.Lock()
	r := t.rows[ticker]
	next := *r
	edit(&next)
	t.rows[ticker] = &next
	venue, cat := r.Ticker.Venue, string(r.Ticker.Category)
	t.revs[[2]string{venue, cat}]++
	rev := t.revs[[2]string{venue, cat}]
	t.mu.Unlock()
	subject, err := symnats.ChangedSubject(venue, cat)
	if err != nil {
		return err
	}
	b, err := proto.Marshal(&symv1.Changed{Venue: venue, Category: cat, Revision: rev})
	if err != nil {
		return err
	}
	if err := t.nc.Publish(subject, b); err != nil {
		return err
	}
	return t.nc.Flush()
}

func (t *symTable) find(ok func(*symbol.Info) bool) (symbol.Info, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, r := range t.rows {
		if ok(r) {
			return *r, nil
		}
	}
	return symbol.Info{}, sym.ErrNotFound
}

func (t *symTable) GetByTicker(_ context.Context, ticker string, _ bool) (symbol.Info, error) {
	return t.find(func(r *symbol.Info) bool { return r.Ticker.String() == ticker })
}

func (t *symTable) GetByUID(_ context.Context, uid uint32, _ bool) (symbol.Info, error) {
	return t.find(func(r *symbol.Info) bool { return r.UID == uid })
}

func (t *symTable) Reverse(_ context.Context, k symbol.ExchKey, _ bool) (symbol.Info, error) {
	return t.find(func(r *symbol.Info) bool {
		return r.Ticker.Venue == k.Venue && r.Ticker.Category == k.Category && r.ExchTicker == k.ExchTicker
	})
}

func (t *symTable) List(_ context.Context, venue string, c symbol.Category, offset int64, limit int, _ bool) ([]symbol.Info, uint32, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	var all []symbol.Info
	for _, r := range t.rows {
		if r.Ticker.Venue == venue && r.Ticker.Category == c {
			all = append(all, *r)
		}
	}
	slices.SortFunc(all, func(a, b symbol.Info) int { return strings.Compare(a.Ticker.String(), b.Ticker.String()) })
	total := uint32(len(all))
	all = all[min(int(offset), len(all)):]
	return all[:min(limit, len(all))], total, nil
}

func (t *symTable) Revisions(context.Context) ([]sym.TableRevision, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	var out []sym.TableRevision
	for k, v := range t.revs {
		out = append(out, sym.TableRevision{Venue: k[0], Category: symbol.Category(k[1]), Revision: v})
	}
	return out, nil
}
