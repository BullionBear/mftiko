// Command paper is a TD worker written to PROTOCOL §14, with a simulated exchange in the process. It uses mftiko's
// contract packages and nothing else of it. venue.go is the exchange; for a real one, replace that file. account.go is
// what every TD worker has to do.
//
// See README.md for its params and for the conformance run.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/common/v1"
	tdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/tdctl/v1"
	"github.com/BullionBear/mftiko/contract/wire/c4"
	"github.com/BullionBear/mftiko/contract/wire/tdsubject"
)

func main() {
	log.SetFlags(log.LstdFlags | log.LUTC)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	fd := 3
	if v, err := strconv.Atoi(os.Getenv("MFTIKO_CTL_FD")); err == nil {
		fd = v
	}
	os.Exit(c4.Serve(ctx, os.NewFile(uintptr(fd), "ctl"), c4.Config{
		Kind: "account", Contract: "tdctl.v1", Contracts: []string{"worker.v1", "tdctl.v1", "td.v1"}, Release: "v1",
		Log: func(msg string, err error) { log.Printf("%s: %v", msg, err) },
	}, &worker{}))
}

// params is the account's worker.params.
type params struct {
	State     string             `json:"state"`      // the file the simulated account is in; an absolute path
	Prices    map[string]float64 `json:"prices"`     // by UniversalTicker: what the exchange trades, and at which price it starts
	Walk      float64            `json:"walk"`       // each second a price moves by this, up or down, or stays; 0 holds it
	Asset     string             `json:"asset"`      // USDT
	Cash      float64            `json:"cash"`       // 10000
	LatencyMs int                `json:"latency_ms"` // 5
}

func readParams(raw []byte) (params, error) {
	p := params{Asset: "USDT", Cash: 10000, LatencyMs: 5}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(&p); err != nil {
		return p, fmt.Errorf("params: %w", err)
	}
	if !filepath.IsAbs(p.State) {
		return p, errors.New("params: state has to be the absolute path of a file")
	}
	if len(p.Prices) == 0 || p.Walk < 0 || p.LatencyMs < 0 {
		return p, errors.New("params: prices are required, and walk and latency_ms are not negative")
	}
	for ticker, price := range p.Prices {
		if !(price > 0) {
			return p, fmt.Errorf("params: the price of %s has to be above 0", ticker)
		}
	}
	return p, nil
}

// worker is the C4 side: what the shim says on fd 3 (PROTOCOL §14.3).
type worker struct {
	nc    *nats.Conn
	acct  *account
	order string // the subject
	sub   *nats.Subscription
}

// Init connects, and answers td.view from here on.
func (w *worker) Init(_ context.Context, s *c4.Session, payload []byte) error {
	in := &tdctlv1.InitPayload{}
	if err := proto.Unmarshal(payload, in); err != nil {
		return errors.New("the payload does not parse")
	}
	// A real exchange would take in.GetCredentials() here. They must not be in an error or in the log.
	p, err := readParams(in.GetParams())
	if err != nil {
		return err
	}
	var view, evt string
	if w.order, err = tdsubject.Order(in.GetTdInstance(), in.GetApiId()); err != nil {
		return err
	}
	if view, err = tdsubject.View(in.GetTdInstance(), in.GetApiId()); err != nil {
		return err
	}
	if evt, err = tdsubject.Evt(in.GetTdInstance(), in.GetApiId()); err != nil {
		return err
	}
	c := in.GetNats()
	if w.nc, err = nats.Connect(os.Getenv("MFTIKO_NATS_URL"), nats.Name("paper"), nats.MaxReconnects(-1),
		nats.UserJWTAndSeed(c.GetUserJwt(), c.GetSeed()), nats.CustomInboxPrefix(c.GetInboxPrefix())); err != nil {
		return fmt.Errorf("NATS: %w", err)
	}
	syms, err := openSymbols(w.nc)
	if err != nil {
		return err
	}
	v, err := openVenue(p)
	if err != nil {
		return fmt.Errorf("the simulated exchange: %w", err)
	}
	incarnation, err := strconv.ParseUint(os.Getenv("MFTIKO_INCARNATION"), 10, 32)
	if err != nil {
		return errors.New("MFTIKO_INCARNATION is not a number")
	}
	w.acct = newAccount(v, syms, &commonv1.WorkerRef{Key: os.Getenv("MFTIKO_WORKER_KEY"), Incarnation: uint32(incarnation)})
	w.acct.publish = func(b []byte) {
		if err := w.nc.Publish(evt, b); err != nil {
			log.Printf("td.evt: %v", err)
		}
	}
	w.acct.report = func(r *tdctlv1.Report) {
		if err := s.Report(r); err != nil {
			log.Printf("report: %v", err)
		}
	}
	if _, err := w.nc.Subscribe(view, func(m *nats.Msg) { respond(m, w.acct.view(m.Data)) }); err != nil {
		return err
	}
	return w.nc.Flush()
}

func respond(m *nats.Msg, reply proto.Message) {
	b, err := proto.Marshal(reply)
	if err == nil {
		err = m.Respond(b)
	}
	if err != nil {
		log.Printf("%s: %v", m.Subject, err)
	}
}

// Start returns once the account is READY, and serves td.order from then on.
func (w *worker) Start(ctx context.Context, _ []byte) error {
	ready := make(chan struct{})
	var once sync.Once
	go w.acct.follow(func() { once.Do(func() { close(ready) }) })
	go func() {
		for send := range w.acct.requests {
			send()
		}
	}()
	select {
	case <-ready:
	case <-ctx.Done():
		return ctx.Err()
	}
	var err error
	w.sub, err = w.nc.Subscribe(w.order, func(m *nats.Msg) {
		reply, then := w.acct.handle(m.Data)
		respond(m, reply)
		if then != nil {
			then()
		}
	})
	if err != nil {
		return err
	}
	return w.nc.Flush()
}

// Run waits for the end. The orders stay where they are: they belong to the strategies.
func (w *worker) Run(ctx context.Context) error {
	<-ctx.Done()
	w.sub.Unsubscribe() //nolint:errcheck // the process ends
	w.nc.Flush()        //nolint:errcheck // the process ends
	return ctx.Err()
}

// Live has nothing for TD yet.
func (w *worker) Live([]byte) error { return nil }
