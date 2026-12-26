// Package sbe decodes Binance's spot market data streams in SBE: schema id 1, version 0, "spot_stream"
// (https://github.com/binance/binance-spot-api-docs/blob/master/sbe/schemas/stream_1_0.xml).
//
// It is written by hand from that file, for the three messages this worker subscribes to. Everything is little endian.
// Every size on the wire is used as it is given, so a longer block or group entry, which is how the schema grows
// within its id, is read as before and the rest of it skipped.
package sbe

import (
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"

	"github.com/BullionBear/mftiko/sdk/book"
)

// SchemaID is the schema this package reads. Another id is another layout.
const SchemaID = 1

// Kind is one message of the schema. Its value is the template id.
type Kind uint16

const (
	Trades    Kind = 10000 // <symbol>@trade
	BestQuote Kind = 10001 // <symbol>@bestBidAsk
	DepthDiff Kind = 10003 // <symbol>@depth
)

// Root block lengths, and the entry lengths of the repeating groups, in version 0.
const (
	headerLen     = 8
	tradesBlock   = 8 + 8 + 1 + 1
	quoteBlock    = 8 + 8 + 1 + 1 + 4*8
	diffBlock     = 8 + 8 + 8 + 1 + 1
	tradeEntry    = 8 + 8 + 8 + 1 // isBestMatch is a constant: it is not on the wire
	levelEntry    = 8 + 8
	groupLen      = 2 + 4 // groupSizeEncoding
	groupLen16    = 2 + 2 // groupSize16Encoding
	microsecondNs = 1000
)

// Event is one message. Symbol, Trades, Bids and Asks belong to the Decoder and change with its next Decode.
type Event struct {
	Kind   Kind
	Symbol []byte
	TsNs   int64 // the trades' transactTime, otherwise eventTime
	// First and Last are the ids the event covers: the trade ids, the one bookUpdateId of a quote, or
	// firstBookUpdateId and lastBookUpdateId. Two connections are lined up by them.
	First, Last int64

	Trades                   []Trade
	Bid, BidQty, Ask, AskQty float64
	Bids, Asks               []book.Level // a quantity of 0 deletes the level
}

// Trade is one trade.
type Trade struct {
	ID         int64
	Price, Qty float64
	BuyerMaker bool
}

// Clone is a copy that outlives the next Decode.
func (e *Event) Clone() *Event {
	c := *e
	c.Symbol = append([]byte(nil), e.Symbol...)
	c.Trades = append([]Trade(nil), e.Trades...)
	c.Bids = append([]book.Level(nil), e.Bids...)
	c.Asks = append([]book.Level(nil), e.Asks...)
	return &c
}

// ErrTemplate is a message this package does not decode. It is not a broken frame.
var ErrTemplate = errors.New("sbe: a template this worker does not read")

var errShort = errors.New("sbe: the frame is shorter than its message")

// Decoder decodes one connection's frames. It allocates only while its slices grow, and for a mantissa above 2^53.
type Decoder struct{ ev Event }

// Decode reads one binary frame. The Event is good until the next call.
func (d *Decoder) Decode(frame []byte) (*Event, error) {
	if len(frame) < headerLen {
		return nil, errShort
	}
	block := int(binary.LittleEndian.Uint16(frame))
	kind := Kind(binary.LittleEndian.Uint16(frame[2:]))
	if id := binary.LittleEndian.Uint16(frame[4:]); id != SchemaID {
		return nil, fmt.Errorf("sbe: schema id %d: this worker reads %d", id, SchemaID)
	}
	want := 0
	switch kind {
	case Trades:
		want = tradesBlock
	case BestQuote:
		want = quoteBlock
	case DepthDiff:
		want = diffBlock
	default:
		return nil, fmt.Errorf("%w: %d", ErrTemplate, uint16(kind))
	}
	if block < want {
		return nil, fmt.Errorf("sbe: template %d has a block of %d bytes, not %d", uint16(kind), block, want)
	}
	r := reader{b: frame[headerLen:]}
	root := r.next(block)
	if r.short {
		return nil, errShort
	}
	e := &d.ev
	*e = Event{Kind: kind, Trades: e.Trades[:0], Bids: e.Bids[:0], Asks: e.Asks[:0]}
	switch kind {
	case Trades:
		e.TsNs = i64(root, 8) * microsecondNs
		px, qty := int8(root[16]), int8(root[17])
		n, size := r.group(groupLen, tradeEntry)
		for range n {
			t := r.next(size)
			if r.short {
				return nil, errShort
			}
			e.Trades = append(e.Trades, Trade{
				ID: i64(t, 0), Price: decimal(i64(t, 8), px), Qty: decimal(i64(t, 16), qty), BuyerMaker: t[24] == 1,
			})
		}
		if len(e.Trades) > 0 {
			e.First, e.Last = e.Trades[0].ID, e.Trades[len(e.Trades)-1].ID
		}
	case BestQuote:
		e.TsNs = i64(root, 0) * microsecondNs
		e.First, e.Last = i64(root, 8), i64(root, 8)
		px, qty := int8(root[16]), int8(root[17])
		e.Bid, e.BidQty = decimal(i64(root, 18), px), decimal(i64(root, 26), qty)
		e.Ask, e.AskQty = decimal(i64(root, 34), px), decimal(i64(root, 42), qty)
	case DepthDiff:
		e.TsNs = i64(root, 0) * microsecondNs
		e.First, e.Last = i64(root, 8), i64(root, 16)
		px, qty := int8(root[24]), int8(root[25])
		e.Bids = r.levels(e.Bids, px, qty)
		e.Asks = r.levels(e.Asks, px, qty)
	}
	if n := r.next(1); !r.short {
		e.Symbol = r.next(int(n[0]))
	}
	switch {
	case r.err != nil:
		return nil, r.err
	case r.short:
		return nil, errShort
	case e.Last < e.First:
		return nil, fmt.Errorf("sbe: template %d covers ids %d to %d", uint16(kind), e.First, e.Last)
	}
	return e, nil
}

// reader walks a frame. After a read past the end, short stays set and next returns nothing usable.
type reader struct {
	b     []byte
	short bool
	err   error
}

func (r *reader) next(n int) []byte {
	if r.short || n > len(r.b) {
		r.short = true
		return nil
	}
	out := r.b[:n]
	r.b = r.b[n:]
	return out
}

// group reads a group's dimensions: how many entries, and how long each is on the wire. The count is checked against
// what is left of the frame, so a damaged one cannot run on.
func (r *reader) group(dim, entry int) (n, size int) {
	h := r.next(dim)
	if r.short {
		return 0, 0
	}
	size = int(binary.LittleEndian.Uint16(h))
	if dim == groupLen {
		n = int(binary.LittleEndian.Uint32(h[2:]))
	} else {
		n = int(binary.LittleEndian.Uint16(h[2:]))
	}
	if n == 0 {
		return 0, 0
	}
	if size < entry {
		r.err = fmt.Errorf("sbe: a group entry of %d bytes, not %d", size, entry)
		return 0, 0
	}
	if n > len(r.b)/size {
		r.short = true
		return 0, 0
	}
	return n, size
}

func (r *reader) levels(out []book.Level, px, qty int8) []book.Level {
	n, size := r.group(groupLen16, levelEntry)
	for range n {
		l := r.next(size)
		out = append(out, book.Level{Price: decimal(i64(l, 0), px), Size: decimal(i64(l, 8), qty)})
	}
	return out
}

func i64(b []byte, at int) int64 { return int64(binary.LittleEndian.Uint64(b[at:])) }

// pow10 are the powers of ten that a float64 holds exactly.
var pow10 = [...]float64{1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16,
	1e17, 1e18, 1e19, 1e20, 1e21, 1e22}

// decimal is mantissa × 10^exp, rounded once: the float64 that parsing the same number as text gives, so that a price
// is equal to the one of the JSON streams bit for bit.
func decimal(mantissa int64, exp int8) float64 {
	const exact = 1 << 53
	if mantissa <= exact && mantissa >= -exact {
		switch {
		case exp <= 0 && int(-int16(exp)) < len(pow10):
			return float64(mantissa) / pow10[-int16(exp)]
		case exp > 0 && int(exp) < len(pow10):
			return float64(mantissa) * pow10[exp]
		}
	}
	// 2^63 × 10^±128 is inside float64's range, so this cannot fail.
	v, _ := strconv.ParseFloat(strconv.FormatInt(mantissa, 10)+"e"+strconv.Itoa(int(exp)), 64)
	return v
}
