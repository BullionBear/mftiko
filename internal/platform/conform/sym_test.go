package conform

import (
	"context"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/rs/zerolog"
	"google.golang.org/protobuf/proto"

	symv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/sym/v1"
	"github.com/BullionBear/mftiko/contract/symbol"
	"github.com/BullionBear/mftiko/internal/platform/natsdev"
	"github.com/BullionBear/mftiko/internal/platform/natsx"
	"github.com/BullionBear/mftiko/internal/sym"
	"github.com/BullionBear/mftiko/internal/sym/symnats"
)

// The stand-in answers every request as SYM's own service does over the same rows, byte for byte. Without this a
// worker could pass against a SYM that does not exist.
func TestSYMAnswersLikeTheService(t *testing.T) {
	parse := func(s string) symbol.UniversalTicker {
		u, err := symbol.Parse(s)
		if err != nil {
			t.Fatal(err)
		}
		return u
	}
	rows := []symbol.Info{
		{UID: 11, Ticker: parse("Binance_Spot_BTCUSDT"), ExchTicker: "BTCUSDT", Base: "BTC", Quote: "USDT", PriceCcy: "USDT",
			Status: symbol.Tradable, Filters: symbol.Filters{symbol.PriceTick: 0.01, "max_qty": math.NaN()}, UpdatedAtNs: 5},
		{UID: 12, Ticker: parse("Binance_Spot_ETHUSDT"), ExchTicker: "ETHUSDT", Status: symbol.Halted},
		{UID: 13, Ticker: parse("Binance_Spot_XRPUSDT"), ExchTicker: "XRPUSDT", Status: symbol.Delisted},
		{UID: 14, Ticker: parse("Binance_Perp_BTCUSDT"), ExchTicker: "BTCUSDT", Status: symbol.Tradable, ContractSize: 0.001,
			ContractValueCcy: "BTC", Settle: "USDT"},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n, err := StartNATS(natsdev.Options{MDInsts: []string{"md-a"}})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	n2, err := StartNATS(natsdev.Options{MDInsts: []string{"md-a"}})
	if err != nil {
		t.Fatal(err)
	}
	defer n2.Close()
	fake, err := StartSYM(ctx, n, nil, rows)
	if err != nil {
		t.Fatal(err)
	}
	defer fake.Close()
	nc, err := natsx.Connect(n2.URL(), natsx.Options{Name: "sym", CredsFile: n2.File(n2.Manifest.Sym[0].Creds)})
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	if _, err := symnats.Serve(ctx, nc, sym.NewService(store(rows), nil, zerolog.Nop()), zerolog.Nop()); err != nil {
		t.Fatal(err)
	}
	ask := func(n *NATS, body []byte) string {
		c, err := n.Client("asker", []string{"sym"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		m, err := c.Request("sym", body, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		return header(m) + string(m.Data)
	}
	var reqs []*symv1.Request
	for _, inactive := range []bool{false, true} {
		for _, x := range []string{"Binance_Spot_BTCUSDT", "Binance_Spot_ETHUSDT", "Binance_Spot_XRPUSDT", "Binance_Perp_BTCUSDT", "Okx_Spot_BTCUSDT", "nonsense"} {
			reqs = append(reqs, &symv1.Request{Req: &symv1.Request_Get{Get: &symv1.GetRequest{UniversalTicker: x, IncludeInactive: inactive}}})
		}
		for _, uid := range []uint32{0, 11, 13, 99} {
			reqs = append(reqs, &symv1.Request{Req: &symv1.Request_GetByUid{GetByUid: &symv1.GetByUidRequest{Uid: uid, IncludeInactive: inactive}}})
		}
		for _, x := range []string{"BTCUSDT", "XRPUSDT", "NONE"} {
			reqs = append(reqs, &symv1.Request{Req: &symv1.Request_Reverse{Reverse: &symv1.ReverseRequest{Venue: "Binance", Category: "Spot", ExchTicker: x, IncludeInactive: inactive}}})
		}
		for _, page := range [][2]uint32{{0, 0}, {1, 1}, {1, 0}, {0, 9}, {1_000_000, 0}} {
			reqs = append(reqs, &symv1.Request{Req: &symv1.Request_List{List: &symv1.ListRequest{Venue: "Binance", Category: "Spot", Limit: page[0], Offset: page[1], IncludeInactive: inactive}}})
		}
	}
	reqs = append(reqs, &symv1.Request{}, &symv1.Request{Req: &symv1.Request_Revisions{Revisions: &symv1.RevisionsRequest{}}},
		&symv1.Request{Req: &symv1.Request_Refresh{Refresh: &symv1.RefreshRequest{}}})
	bodies := [][]byte{{0xff, 0xff}}
	for _, r := range reqs {
		b, err := proto.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		bodies = append(bodies, b)
	}
	for i, b := range bodies {
		got, want := normal(ask(n, b)), normal(ask(n2, b))
		if got != want {
			t.Errorf("request %d (%x)\n got %q\nwant %q", i, b, got, want)
		}
	}
}

func header(m *nats.Msg) string {
	var out []string
	for k, v := range m.Header {
		out = append(out, k+"="+strings.Join(v, ","))
	}
	slices.Sort(out)
	return strings.Join(out, ";") + "|"
}

// normal makes a reply comparable: a map is not marshalled in a fixed order.
func normal(s string) string {
	head, body, _ := strings.Cut(s, "|")
	r := &symv1.Reply{}
	if head != "" || proto.Unmarshal([]byte(body), r) != nil {
		return s
	}
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(r)
	if err != nil {
		return s
	}
	return head + "|" + string(b)
}

// store is SYM's Reader over a slice.
type store []symbol.Info

func (t store) find(inactive bool, ok func(symbol.Info) bool) (symbol.Info, error) {
	for _, r := range t {
		if ok(r) && (inactive || active(&r)) {
			return r, nil
		}
	}
	return symbol.Info{}, sym.ErrNotFound
}

func (t store) GetByTicker(_ context.Context, ticker string, inactive bool) (symbol.Info, error) {
	return t.find(inactive, func(r symbol.Info) bool { return r.Ticker.String() == ticker })
}

func (t store) GetByUID(_ context.Context, uid uint32, inactive bool) (symbol.Info, error) {
	return t.find(inactive, func(r symbol.Info) bool { return r.UID == uid })
}

func (t store) Reverse(_ context.Context, k symbol.ExchKey, inactive bool) (symbol.Info, error) {
	return t.find(inactive, func(r symbol.Info) bool {
		return r.Ticker.Venue == k.Venue && r.Ticker.Category == k.Category && r.ExchTicker == k.ExchTicker
	})
}

func (t store) List(_ context.Context, venue string, c symbol.Category, offset int64, limit int, inactive bool) ([]symbol.Info, uint32, error) {
	var all []symbol.Info
	for _, r := range t {
		if r.Ticker.Venue == venue && r.Ticker.Category == c && (inactive || active(&r)) {
			all = append(all, r)
		}
	}
	slices.SortFunc(all, func(a, b symbol.Info) int { return strings.Compare(a.Ticker.String(), b.Ticker.String()) })
	total := uint32(len(all))
	all = all[min(int(offset), len(all)):]
	return all[:min(limit, len(all))], total, nil
}

func (t store) Revisions(context.Context) ([]sym.TableRevision, error) {
	return []sym.TableRevision{{Venue: "Binance", Category: symbol.Perp, Revision: 1}, {Venue: "Binance", Category: symbol.Spot, Revision: 1}}, nil
}
