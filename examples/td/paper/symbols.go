package main

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	symv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/sym/v1"
)

// symbols asks SYM about instruments (PROTOCOL §7.3) and keeps the answers until SYM says that something changed.
type symbols struct {
	nc *nats.Conn

	mu    sync.Mutex
	round uint64 // counts the notices: an answer from before one is not kept
	kept  map[any]*symv1.SymbolInfo
}

func openSymbols(nc *nats.Conn) (*symbols, error) {
	s := &symbols{nc: nc, kept: map[any]*symv1.SymbolInfo{}}
	_, err := nc.Subscribe("sym.v1.changed.>", func(*nats.Msg) {
		s.mu.Lock()
		s.round++
		clear(s.kept)
		s.mu.Unlock()
	})
	return s, err
}

// byUID and byTicker find an instrument whatever its status is.
func (s *symbols) byUID(uid uint32) (*symv1.SymbolInfo, error) {
	return s.ask(uid, &symv1.Request{Req: &symv1.Request_GetByUid{GetByUid: &symv1.GetByUidRequest{Uid: uid, IncludeInactive: true}}})
}

func (s *symbols) byTicker(ticker string) (*symv1.SymbolInfo, error) {
	return s.ask(ticker, &symv1.Request{Req: &symv1.Request_Get{Get: &symv1.GetRequest{UniversalTicker: ticker, IncludeInactive: true}}})
}

func (s *symbols) ask(key any, q *symv1.Request) (*symv1.SymbolInfo, error) {
	s.mu.Lock()
	info, round := s.kept[key], s.round
	s.mu.Unlock()
	if info != nil {
		return info, nil
	}
	b, err := proto.Marshal(q)
	if err != nil {
		return nil, err
	}
	m, err := s.nc.Request("sym", b, 2*time.Second)
	if err != nil {
		return nil, fmt.Errorf("SYM: %w", err)
	}
	r := &symv1.Reply{}
	if err := proto.Unmarshal(m.Data, r); err != nil {
		return nil, errors.New("SYM: the reply does not parse")
	}
	if e := r.GetError(); e != "" {
		return nil, errors.New("SYM: " + e)
	}
	if info = r.GetInfo(); info == nil {
		return nil, errors.New("SYM: the reply has no instrument")
	}
	s.mu.Lock()
	if s.round == round {
		s.kept[key] = info
	}
	s.mu.Unlock()
	return info, nil
}
