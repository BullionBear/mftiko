package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	"example.com/binance-sbe/sbe"
	"github.com/BullionBear/mftiko/sdk/md"
)

const (
	maxStreams  = 1024                   // the venue's limit for one connection
	perRequest  = 100                    // streams in one SUBSCRIBE
	requestGap  = 300 * time.Millisecond // the venue takes 5 messages a second, and our pongs count
	ackTimeout  = 10 * time.Second
	dialTimeout = 10 * time.Second
	idleTimeout = time.Minute // the venue pings every 20 s
	steadyAfter = 30 * time.Second
	readLimit   = 8 << 20
)

// conn is one websocket and the Link it publishes on.
type conn struct {
	link *md.Link
	ws   *websocket.Conn
	born time.Time
	ctx  context.Context // ends with the connection
	stop context.CancelFunc
	kick chan struct{} // the wanted streams changed
	seen atomic.Int64  // when something last came, a ping included
	dec  sbe.Decoder

	// Under engine.mu.
	subs     map[id]bool // asked for on this connection; true once the venue has accepted it
	reqs     map[int]request
	lastReq  int
	refused  map[id]bool // over maxStreams
	retired  bool        // a new connection is wanted
	goesAt   time.Time   // when the venue said it will close
	settled  time.Time   // when every wanted stream had been accepted
	unknown  map[string]bool
	closeErr error
}

type request struct {
	add bool
	ids []id
	at  time.Time
}

// dial opens a connection and brings its Link up. A nil conn with a nil error does not happen; fatal means that the
// platform is gone.
func (e *engine) dial(ctx context.Context) (c *conn, fatal bool, err error) {
	link, err := e.w.Dial()
	if err != nil {
		return nil, true, err
	}
	c = &conn{
		link: link, born: time.Now(), kick: make(chan struct{}, 1),
		subs: map[id]bool{}, reqs: map[int]request{}, refused: map[id]bool{}, unknown: map[string]bool{},
	}
	c.seen.Store(time.Now().UnixNano())
	dctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	ws, resp, err := websocket.Dial(dctx, e.src.p.WSURL, &websocket.DialOptions{
		HTTPHeader: http.Header{"X-MBX-APIKEY": {e.src.key}},
		// A redirect would carry the API key to wherever it points.
		HTTPClient:     &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		OnPingReceived: func(context.Context, []byte) bool { c.seen.Store(time.Now().UnixNano()); return true },
	})
	if err != nil {
		link.Down()
		return nil, false, dialError(resp, err, e.src.key)
	}
	ws.SetReadLimit(readLimit)
	c.ws = ws
	c.ctx, c.stop = context.WithCancel(ctx)
	link.Up()
	return c, false, nil
}

// dialError is what the venue answered instead of a websocket, without the key.
func dialError(resp *http.Response, err error, key string) error {
	if resp == nil || resp.StatusCode == http.StatusSwitchingProtocols {
		return errors.New(strings.ReplaceAll(err.Error(), key, "(key)"))
	}
	var body []byte
	if resp.Body != nil {
		body, _ = io.ReadAll(io.LimitReader(resp.Body, 300))
	}
	hint := ""
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		hint = " (is the API key active, and this host on its IP list?)"
	}
	return fmt.Errorf("the venue answered %d%s: %s", resp.StatusCode, hint, strings.ReplaceAll(string(body), key, "(key)"))
}

// read runs until the connection ends, and returns why.
func (e *engine) read(c *conn) error {
	buf := make([]byte, 0, 64<<10)
	for {
		typ, r, err := c.ws.Reader(c.ctx)
		if err != nil {
			return err
		}
		if buf, err = readAll(r, buf[:0]); err != nil {
			return err
		}
		c.seen.Store(time.Now().UnixNano())
		if typ == websocket.MessageText {
			if err := e.control(c, buf); err != nil {
				return err
			}
			continue
		}
		ev, err := c.dec.Decode(buf)
		if errors.Is(err, sbe.ErrTemplate) {
			e.once(c, err.Error())
			continue
		}
		if err != nil {
			return err // a frame that does not follow the schema: nothing after it can be trusted
		}
		e.event(c, ev)
	}
}

func readAll(r io.Reader, buf []byte) ([]byte, error) {
	for {
		if len(buf) == cap(buf) {
			buf = append(buf, 0)[:len(buf)]
		}
		n, err := r.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if err == io.EOF {
			return buf, nil
		}
		if err != nil {
			return buf, err
		}
	}
}

// control reads a text frame: the answer to a request, or serverShutdown.
func (e *engine) control(c *conn, raw []byte) error {
	var m struct {
		ID    *int   `json:"id"`
		Event string `json:"e"`
		Sent  int64  `json:"E"` // unused, but without it encoding/json, which ignores case, puts it into Event
		At    int64  `json:"T"`
		Code  *int   `json:"code"`
		Msg   string `json:"msg"`
		Error *struct {
			Code int    `json:"code"`
			Msg  string `json:"msg"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		return fmt.Errorf("a text frame that is not JSON: %w", err)
	}
	switch {
	case m.Event == "serverShutdown":
		e.retire(c, time.UnixMilli(m.At), "serverShutdown")
	case m.Error != nil:
		return fmt.Errorf("the venue refused a request: %d %s", m.Error.Code, m.Error.Msg)
	case m.Code != nil:
		return fmt.Errorf("the venue refused a request: %d %s", *m.Code, m.Msg)
	case m.ID != nil:
		e.accepted(c, *m.ID)
	}
	return nil
}

// write sends what brings the connection's streams to the wanted ones, at the venue's rate.
func (e *engine) write(c *conn) {
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-c.kick:
		}
		for {
			msg := e.request(c)
			if msg == nil {
				break
			}
			if err := c.ws.Write(c.ctx, websocket.MessageText, msg); err != nil {
				return // read ends with it too
			}
			if !sleep(c.ctx, requestGap) {
				return
			}
		}
	}
}

func notify(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
