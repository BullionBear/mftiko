package conform

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"

	"google.golang.org/protobuf/proto"

	symv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/sym/v1"
	"github.com/BullionBear/mftiko/contract/symbol"
	"github.com/BullionBear/mftiko/internal/platform/natsx"
)

// SYM stands in for the symbol service: C6's sym subject and its change notices over a table in memory (PROTOCOL
// §7.3). The platform packages do not import a plane, so this is not SYM's own code; TestSYMAnswersLikeTheService
// compares the two.
type SYM struct {
	nc *natsx.Conn

	mu   sync.Mutex
	rows map[string]*symbol.Info // by UniversalTicker
	revs map[[2]string]int64
}

// StartSYM serves rows, and a plain tradable row for each of tickers that has none.
func StartSYM(ctx context.Context, n *NATS, tickers []string, rows []symbol.Info) (*SYM, error) {
	t := &SYM{rows: map[string]*symbol.Info{}, revs: map[[2]string]int64{}}
	for i := range rows {
		row := rows[i]
		t.rows[row.Ticker.String()] = &row
	}
	for _, ticker := range tickers {
		if t.rows[ticker] != nil {
			continue
		}
		u, err := symbol.Parse(ticker)
		if err != nil {
			return nil, fmt.Errorf("conformance: ticker %q: %w", ticker, err)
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
		t.revs[tableOf(r)] = 1
	}
	var err error
	if t.nc, err = natsx.Connect(n.URL(), natsx.Options{Name: "conformance-sym", CredsFile: n.File(n.Manifest.Sym[0].Creds)}); err != nil {
		return nil, err
	}
	if _, err = t.nc.Serve(ctx, "sym", "sym", func() proto.Message { return &symv1.Request{} }, t.answer); err != nil {
		t.nc.Close()
		return nil, err
	}
	return t, nil
}

// Close ends the connection.
func (t *SYM) Close() { t.nc.Close() }

// Info is a copy of a ticker's row, empty when it has none.
func (t *SYM) Info(ticker string) symbol.Info {
	t.mu.Lock()
	defer t.mu.Unlock()
	if r := t.rows[ticker]; r != nil {
		return *r
	}
	return symbol.Info{}
}

// Change edits one row, advances its table's revision and publishes the notice (E04-D057).
func (t *SYM) Change(ticker string, edit func(*symbol.Info)) error {
	t.mu.Lock()
	r := t.rows[ticker]
	if r == nil {
		t.mu.Unlock()
		return fmt.Errorf("conformance: no row for %s", ticker)
	}
	next := *r
	edit(&next)
	t.rows[ticker] = &next
	k := tableOf(r)
	t.revs[k]++
	note := &symv1.Changed{Venue: k[0], Category: k[1], Revision: t.revs[k]}
	t.mu.Unlock()
	b, err := proto.Marshal(note)
	if err != nil {
		return err
	}
	if err := t.nc.Publish("sym.v1.changed."+k[0]+"."+k[1], b); err != nil {
		return err
	}
	return t.nc.Flush()
}

func tableOf(r *symbol.Info) [2]string { return [2]string{r.Ticker.Venue, string(r.Ticker.Category)} }

func (t *SYM) answer(_ context.Context, m proto.Message) (proto.Message, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch r := m.(*symv1.Request).GetReq().(type) {
	case *symv1.Request_Get:
		ticker := r.Get.GetUniversalTicker()
		if _, err := symbol.Parse(ticker); err != nil {
			return nil, fmt.Errorf("invalid: ticker %q is not a universal ticker", ticker)
		}
		return t.one("ticker "+ticker, r.Get.GetIncludeInactive(), func(i *symbol.Info) bool { return i.Ticker.String() == ticker })
	case *symv1.Request_GetByUid:
		uid := r.GetByUid.GetUid()
		if !symbol.ValidUID(uid) {
			return nil, fmt.Errorf("not_found: uid %d not found; %d is not a valid uid", uid, uid)
		}
		return t.one(fmt.Sprintf("uid %d", uid), r.GetByUid.GetIncludeInactive(), func(i *symbol.Info) bool { return i.UID == uid })
	case *symv1.Request_Reverse:
		v, c, x := r.Reverse.GetVenue(), r.Reverse.GetCategory(), r.Reverse.GetExchTicker()
		return t.one(fmt.Sprintf("exch_ticker %q for %s/%s", x, v, c), r.Reverse.GetIncludeInactive(),
			func(i *symbol.Info) bool { return tableOf(i) == [2]string{v, c} && i.ExchTicker == x })
	case *symv1.Request_List:
		return t.list(r.List)
	case *symv1.Request_Revisions:
		out := &symv1.RevisionList{}
		for k, v := range t.revs {
			out.Tables = append(out.Tables, &symv1.TableRevision{Venue: k[0], Category: k[1], Revision: v})
		}
		slices.SortFunc(out.Tables, func(a, b *symv1.TableRevision) int {
			return strings.Compare(a.GetVenue()+"/"+a.GetCategory(), b.GetVenue()+"/"+b.GetCategory())
		})
		return &symv1.Reply{Result: &symv1.Reply_Revisions{Revisions: out}}, nil
	case *symv1.Request_Refresh:
		return nil, errors.New("unavailable: refresh is not served by this process")
	}
	return nil, errors.New("invalid: request is empty")
}

func (t *SYM) one(what string, inactive bool, ok func(*symbol.Info) bool) (proto.Message, error) {
	for _, r := range t.rows {
		if ok(r) && (inactive || active(r)) {
			return &symv1.Reply{Result: &symv1.Reply_Info{Info: infoOf(r)}}, nil
		}
	}
	where := "active table (include_inactive=false)"
	if inactive {
		where = "active or terminal table (include_inactive=true)"
	}
	return nil, fmt.Errorf("not_found: %s not found in %s", what, where)
}

func (t *SYM) list(q *symv1.ListRequest) (proto.Message, error) {
	limit := int(q.GetLimit())
	if limit > symbol.ListPage {
		return nil, fmt.Errorf("invalid: limit %d exceeds max %d", limit, symbol.ListPage)
	}
	if limit == 0 {
		limit = symbol.ListPage
	}
	var all []*symbol.Info
	for _, r := range t.rows {
		if tableOf(r) == [2]string{q.GetVenue(), q.GetCategory()} && (q.GetIncludeInactive() || active(r)) {
			all = append(all, r)
		}
	}
	slices.SortFunc(all, func(a, b *symbol.Info) int { return strings.Compare(a.Ticker.String(), b.Ticker.String()) })
	out := &symv1.SymbolList{Total: uint32(len(all))}
	for _, r := range all[min(int(q.GetOffset()), len(all)):] {
		if len(out.Symbols) == limit {
			break
		}
		out.Symbols = append(out.Symbols, infoOf(r))
	}
	return &symv1.Reply{Result: &symv1.Reply_List{List: out}}, nil
}

// active is a row SYM answers with unless include_inactive is set.
func active(r *symbol.Info) bool { return r.Status != symbol.Expired && r.Status != symbol.Delisted }

func infoOf(r *symbol.Info) *symv1.SymbolInfo {
	number := func(v float64) *float64 {
		if v == 0 {
			return nil
		}
		return &v
	}
	out := &symv1.SymbolInfo{
		UniversalTicker: r.Ticker.String(), ExchTicker: r.ExchTicker, Base: r.Base, Quote: r.Quote,
		ContractSize: number(r.ContractSize), ContractValueCcy: r.ContractValueCcy, PriceCcy: r.PriceCcy,
		ExpiryNs: r.ExpiryNs, Strike: number(r.Strike), OptionType: r.OptionType,
		Status:      symv1.SymbolStatus(symv1.SymbolStatus_value["SYMBOL_STATUS_"+string(r.Status)]),
		UpdatedAtNs: r.UpdatedAtNs, Uid: r.UID,
	}
	if r.Settle != "" {
		out.Settle = &r.Settle
	}
	for name, v := range r.Filters {
		if out.Filters == nil {
			out.Filters = map[string]*symv1.Bound{}
		}
		b := &symv1.Bound{}
		if !math.IsNaN(v) { // a restriction with no bound (E00-D008)
			b.Value = &v
		}
		out.Filters[name] = b
	}
	return out
}
