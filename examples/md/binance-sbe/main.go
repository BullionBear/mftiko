// Command binance-sbe is an MD worker for Binance spot over SBE market data streams: trade, bestquote and
// orderbook_delta, for the same instruments as the built-in worker and as the same events. See README.md.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/BullionBear/mftiko/sdk/md"
)

// release is what the platform shows: go build -ldflags '-X main.release=v1'.
var release = "dev"

func main() {
	os.Exit(md.Main(md.Config{Name: "binance-sbe", Release: release, Open: open}))
}

// params are sources[].params. All of them may be left out.
type params struct {
	WSURL   string `json:"ws_url"`   // where the SBE streams are
	RESTURL string `json:"rest_url"` // where the depth snapshots are
	Depth   int    `json:"depth"`    // levels a side of a depth snapshot
	MaxAge  int    `json:"max_age_s"`
	// Overlap is how long an old connection stays beside its replacement for the feeds that are too quiet to line up.
	Overlap int `json:"overlap_s"`
}

func defaults() params {
	return params{
		WSURL: "wss://stream-sbe.binance.com:9443/ws", RESTURL: "https://api.binance.com", Depth: 1000,
		MaxAge: 23 * 3600, // the venue ends a connection at 24 h
		// Longer than the time between two pings, so that a dead connection is not taken for a quiet one.
		Overlap: 60,
	}
}

func parseParams(raw []byte) (params, error) {
	p := defaults()
	if len(raw) > 0 {
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&p); err != nil {
			return p, fmt.Errorf("params: %w", err)
		}
	}
	switch {
	case !safeURL(p.WSURL, "wss", "ws"):
		return p, errors.New("params: ws_url has to be wss://, because the API key is sent there")
	case !safeURL(p.RESTURL, "https", "http"):
		return p, errors.New("params: rest_url has to be https://")
	case p.Depth < 1 || p.Depth > 5000:
		return p, errors.New("params: depth is 1 to 5000")
	case p.MaxAge < 1 || p.MaxAge > 24*3600:
		return p, errors.New("params: max_age_s is 1 to 86400")
	case p.Overlap < 1 || p.Overlap > 3600:
		return p, errors.New("params: overlap_s is 1 to 3600")
	}
	p.RESTURL = strings.TrimRight(p.RESTURL, "/")
	return p, nil
}

// safeURL accepts plain text only to this host, where a test's server is.
func safeURL(raw, secure, plain string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.User != nil {
		return false
	}
	if u.Scheme == plain {
		ip := net.ParseIP(u.Hostname())
		return ip != nil && ip.IsLoopback()
	}
	return u.Scheme == secure
}

func open(_ context.Context, in md.Init) (md.Source, error) {
	p, err := parseParams(in.Params)
	if err != nil {
		return nil, err
	}
	switch c := in.Credentials; {
	case c == nil:
		return nil, errors.New("the SBE streams need an API key: name an account in sources[].api_id")
	case !strings.EqualFold(c.KeyType, "ed25519"):
		return nil, fmt.Errorf("the SBE streams take only an ed25519 key, and the account's is %q", c.KeyType)
	case c.Key == "":
		return nil, errors.New("the account has no API key")
	}
	return &source{
		p: p, key: in.Credentials.Key, log: in.Log,
		maxAge: time.Duration(p.MaxAge) * time.Second, overlap: time.Duration(p.Overlap) * time.Second,
	}, nil
}
