package sbe

import (
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"os"
	"strconv"
	"testing"

	"github.com/BullionBear/mftiko/sdk/book"
)

type vector struct {
	Message  string
	Template uint16
	Hex      string
	Values   struct {
		EventTime, TransactTime            int64
		BookUpdateID                       int64 `json:"bookUpdateId"`
		First                              int64 `json:"firstBookUpdateId"`
		Last                               int64 `json:"lastBookUpdateId"`
		PriceExponent, QtyExponent         int
		BidPrice, BidQty, AskPrice, AskQty int64
		Symbol                             string
		Bids, Asks                         []struct{ Price, Qty int64 }
		Trades                             []struct{ ID, Price, Qty, IsBuyerMaker int64 }
	}
}

// vectors were encoded by a program that takes every offset, size and id from Binance's stream_1_0.xml, so they do not
// share this package's reading of it.
func vectors(t testing.TB) (out []vector, frames [][]byte) {
	t.Helper()
	raw, err := os.ReadFile("testdata/vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	for _, v := range out {
		b, err := hex.DecodeString(v.Hex)
		if err != nil {
			t.Fatal(err)
		}
		frames = append(frames, b)
	}
	return out, frames
}

// text is the float64 of a decimal as the JSON streams would give it.
func text(t testing.TB, mantissa int64, exp int) float64 {
	t.Helper()
	v, err := strconv.ParseFloat(strconv.FormatInt(mantissa, 10)+"e"+strconv.Itoa(exp), 64)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestVectors(t *testing.T) {
	vs, frames := vectors(t)
	var d Decoder // one for all of them: nothing of an earlier frame may be left
	seen := map[Kind]int{}
	for i, v := range vs {
		e, err := d.Decode(frames[i])
		if err != nil {
			t.Fatalf("%d %s: %v", i, v.Message, err)
		}
		seen[e.Kind]++
		w, px, qty := v.Values, v.Values.PriceExponent, v.Values.QtyExponent
		if uint16(e.Kind) != v.Template || string(e.Symbol) != w.Symbol {
			t.Fatalf("%d: %d %q, want %d %q", i, e.Kind, e.Symbol, v.Template, w.Symbol)
		}
		levels := func(name string, got []book.Level, want []struct{ Price, Qty int64 }) {
			if len(got) != len(want) {
				t.Fatalf("%d %s: %d levels, want %d", i, name, len(got), len(want))
			}
			for j, l := range want {
				if got[j].Price != text(t, l.Price, px) || got[j].Size != text(t, l.Qty, qty) {
					t.Fatalf("%d %s %d: %v, want %de%d %de%d", i, name, j, got[j], l.Price, px, l.Qty, qty)
				}
			}
		}
		levels("bids", e.Bids, w.Bids)
		levels("asks", e.Asks, w.Asks)
		ts, first, last := w.EventTime, w.BookUpdateID, w.BookUpdateID
		switch e.Kind {
		case Trades:
			ts, first, last = w.TransactTime, w.Trades[0].ID, w.Trades[len(w.Trades)-1].ID
		case BestQuote:
			if e.Bid != text(t, w.BidPrice, px) || e.BidQty != text(t, w.BidQty, qty) ||
				e.Ask != text(t, w.AskPrice, px) || e.AskQty != text(t, w.AskQty, qty) {
				t.Fatalf("%d: %+v, want %+v", i, e, w)
			}
		case DepthDiff:
			first, last = w.First, w.Last
		}
		if e.TsNs != ts*1000 || e.First != first || e.Last != last {
			t.Fatalf("%d: ts %d ids %d..%d, want %d %d..%d", i, e.TsNs, e.First, e.Last, ts*1000, first, last)
		}
		if len(e.Trades) != len(w.Trades) {
			t.Fatalf("%d: %d trades, want %d", i, len(e.Trades), len(w.Trades))
		}
		for j, x := range w.Trades {
			if g := e.Trades[j]; g.ID != x.ID || g.Price != text(t, x.Price, px) || g.Qty != text(t, x.Qty, qty) || g.BuyerMaker != (x.IsBuyerMaker == 1) {
				t.Fatalf("%d trade %d: %+v, want %+v", i, j, g, x)
			}
		}
	}
	if seen[Trades] == 0 || seen[BestQuote] == 0 || seen[DepthDiff] == 0 {
		t.Fatalf("messages seen: %v", seen)
	}
}

// A frame cut anywhere is an error, and never a panic or a shorter event.
func TestCutFrames(t *testing.T) {
	_, frames := vectors(t)
	var d Decoder
	for i, f := range frames {
		for n := range f {
			if e, err := d.Decode(f[:n]); err == nil {
				t.Fatalf("vector %d cut to %d of %d bytes: %+v", i, n, len(f), e)
			}
		}
	}
}

// Within a schema id the blocks and group entries can grow at their ends. The sizes on the wire say by how much.
func TestLongerBlocks(t *testing.T) {
	vs, frames := vectors(t)
	var d, d2 Decoder
	for i, f := range frames {
		if vs[i].Template != uint16(Trades) {
			continue
		}
		block := int(binary.LittleEndian.Uint16(f))
		size := int(binary.LittleEndian.Uint16(f[8+block:]))
		n := int(binary.LittleEndian.Uint32(f[8+block+2:]))
		g := append([]byte(nil), f[:8+block]...)
		binary.LittleEndian.PutUint16(g, uint16(block+5))
		binary.LittleEndian.PutUint16(g[6:], 3) // a later version
		g = append(g, 9, 9, 9, 9, 9)
		g = binary.LittleEndian.AppendUint16(g, uint16(size+2))
		g = binary.LittleEndian.AppendUint32(g, uint32(n))
		at := 8 + block + 6
		for range n {
			g = append(append(g, f[at:at+size]...), 8, 8)
			at += size
		}
		g = append(g, f[at:]...)
		a, err := d.Decode(f)
		if err != nil {
			t.Fatal(err)
		}
		b, err := d2.Decode(g)
		if err != nil {
			t.Fatal(err)
		}
		if len(a.Trades) != len(b.Trades) || a.Trades[n-1] != b.Trades[n-1] || string(a.Symbol) != string(b.Symbol) || a.TsNs != b.TsNs {
			t.Fatalf("%+v\n%+v", a, b)
		}
	}
}

func TestRefuses(t *testing.T) {
	_, frames := vectors(t)
	var d Decoder
	change := func(at int, v uint16) []byte {
		f := append([]byte(nil), frames[0]...)
		binary.LittleEndian.PutUint16(f[at:], v)
		return f
	}
	if _, err := d.Decode(change(2, 10002)); !errors.Is(err, ErrTemplate) {
		t.Errorf("template 10002: %v", err)
	}
	if _, err := d.Decode(change(4, 2)); err == nil || errors.Is(err, ErrTemplate) {
		t.Errorf("schema id 2: %v", err)
	}
	if _, err := d.Decode(change(0, 3)); err == nil {
		t.Error("a block of 3 bytes was read")
	}
}

func TestDecimal(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for range 200000 {
		m := r.Int64() >> r.IntN(63)
		if r.IntN(8) == 0 {
			m = -m
		}
		e := int8(r.IntN(256) - 128)
		if r.IntN(2) == 0 {
			e = int8(r.IntN(12) - 10)
		}
		if got, want := decimal(m, e), text(t, m, int(e)); got != want {
			t.Fatalf("%de%d = %v, want %v", m, e, got, want)
		}
	}
}

func TestCloneIsACopy(t *testing.T) {
	_, frames := vectors(t)
	var d Decoder
	for i := 1; i < len(frames); i++ {
		e, err := d.Decode(frames[i-1])
		if err != nil {
			t.Fatal(err)
		}
		c := e.Clone()
		want, _ := json.Marshal(c)
		if _, err := d.Decode(frames[i]); err != nil {
			t.Fatal(err)
		}
		if got, _ := json.Marshal(c); string(got) != string(want) {
			t.Fatalf("clone %d changed", i)
		}
	}
}

func FuzzDecode(f *testing.F) {
	_, frames := vectors(f)
	for _, b := range frames {
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		var d Decoder
		if e, err := d.Decode(b); err == nil && e.Last < e.First {
			t.Fatalf("%+v", e)
		}
	})
}

func BenchmarkDecode(b *testing.B) {
	vs, frames := vectors(b)
	for _, k := range []Kind{Trades, BestQuote, DepthDiff} {
		at := 0
		for i, v := range vs { // the longest one
			if v.Template == uint16(k) && (Kind(vs[at].Template) != k || len(frames[i]) > len(frames[at])) {
				at = i
			}
		}
		b.Run(vs[at].Message, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(frames[at])))
			var d Decoder
			for b.Loop() {
				if _, err := d.Decode(frames[at]); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
