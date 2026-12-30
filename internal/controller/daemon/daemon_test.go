package daemon

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"google.golang.org/protobuf/proto"

	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/internal/platform/kv"
	"github.com/BullionBear/mftiko/internal/platform/kv/kvtest"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// pollInterval is how often a condition is sampled. It is not the bound: a
// true condition returns at once.
const pollInterval = 20 * time.Millisecond

func until(t *testing.T, within time.Duration, what string, cond func() error) {
	t.Helper()
	deadline := time.Now().Add(within)
	var last error
	for {
		last = cond()
		if last == nil {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("waited %s for %s; last: %v", within, what, last)
		}
		time.Sleep(pollInterval)
	}
}

type safeBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *safeBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *safeBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func testLog(t *testing.T) zerolog.Logger {
	t.Helper()
	buf := &safeBuf{}
	t.Cleanup(func() {
		if t.Failed() && buf.String() != "" {
			t.Logf("log:\n%s", buf.String())
		}
	})
	return zerolog.New(buf)
}

func topology() state.Topology {
	return state.Topology{
		Instances: map[string]string{state.ControllerInstance: "tw", "md-tw-1": "tw", "md-jp-1": "jp"},
	}
}

func applyAuth(t *testing.T, topo state.Topology, srv *kvtest.Server) {
	t.Helper()
	applyPlanes(t, topo, mdPlanes(topo), srv)
}

func applyPlanes(t *testing.T, topo state.Topology, planes map[string]state.Plane, srv *kvtest.Server) {
	t.Helper()
	roles, err := state.StoreRoles(topo, planes)
	if err != nil {
		t.Fatal(err)
	}
	srv.Apply(t, roles)
}

func mdPlanes(topo state.Topology) map[string]state.Plane {
	planes := map[string]state.Plane{}
	for inst := range topo.Instances {
		if inst == state.ControllerInstance {
			continue
		}
		planes[inst] = state.PlaneMD
	}
	return planes
}

func config(srv *kvtest.Server, topo state.Topology, id string, log zerolog.Logger) Config {
	return Config{
		Topology: topo,
		Planes:   mdPlanes(topo),
		DSN:      srv.DSNAs(state.ControllerInstance),
		Term:     state.TermOptions{ID: id},
		Release:  "test",
		Log:      log,
	}
}

func waitFresh(t *testing.T, c *Controller) {
	t.Helper()
	until(t, 30*time.Second, "the view is fresh", func() error {
		if v := c.View(); !v.Fresh() || v.Rev == 0 {
			return fmt.Errorf("rev %d synced %v stale %v", v.Rev, v.Synced, v.Stale)
		}
		return nil
	})
}

type result struct {
	c   *Controller
	err error
}

// pending is a controller whose Start runs on its own goroutine, so a follower
// blocked in Campaign does not block the test.
type pending struct {
	t      *testing.T
	cancel context.CancelFunc
	ch     chan result

	mu   sync.Mutex
	got  result
	took bool
}

func startAsync(t *testing.T, parent context.Context, cfg Config) *pending {
	t.Helper()
	ctx, cancel := context.WithCancel(parent)
	p := &pending{t: t, cancel: cancel, ch: make(chan result, 1)}
	go func() {
		c, err := Start(ctx, cfg)
		p.ch <- result{c, err}
	}()
	t.Cleanup(p.stop)
	return p
}

func (p *pending) ready(within time.Duration) *Controller {
	p.t.Helper()
	r, ok := p.recv(within)
	if !ok {
		p.t.Fatal("controller not elected")
	}
	if r.err != nil {
		p.t.Fatalf("start: %v", r.err)
	}
	return r.c
}

func (p *pending) recv(within time.Duration) (result, bool) {
	p.t.Helper()
	p.mu.Lock()
	if p.took {
		got := p.got
		p.mu.Unlock()
		return got, true
	}
	p.mu.Unlock()
	select {
	case r := <-p.ch:
		p.mu.Lock()
		p.got = r
		p.took = true
		p.mu.Unlock()
		return r, true
	case <-time.After(within):
		return result{}, false
	}
}

// waiting reports whether Start is still blocked. A finished Start is kept for stop.
func (p *pending) waiting() bool {
	p.t.Helper()
	select {
	case r := <-p.ch:
		p.mu.Lock()
		p.got = r
		p.took = true
		p.mu.Unlock()
		return false
	default:
		return true
	}
}

func (p *pending) stop() {
	p.cancel()
	p.mu.Lock()
	took := p.took
	got := p.got
	p.mu.Unlock()
	if !took {
		select {
		case got = <-p.ch:
			p.mu.Lock()
			p.got = got
			p.took = true
			p.mu.Unlock()
		case <-time.After(20 * time.Second):
			p.t.Errorf("controller did not finish starting")
			return
		}
	}
	if got.c == nil {
		return
	}
	done := make(chan struct{})
	go func() {
		got.c.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		p.t.Errorf("controller did not stop")
	}
}

func demand(region string) string {
	return state.MDDemandKey("md-"+region+"-1", "sess", "feed/x")
}

var (
	clientMu sync.Mutex
	clients  = map[*kvtest.Server]*kv.Client{}
)

// client is the owner's client, one per server for the life of the test.
func client(t *testing.T, srv *kvtest.Server) *kv.Client {
	t.Helper()
	clientMu.Lock()
	defer clientMu.Unlock()
	if c := clients[srv]; c != nil {
		return c
	}
	c := srv.Client(t)
	clients[srv] = c
	t.Cleanup(func() {
		clientMu.Lock()
		delete(clients, srv)
		clientMu.Unlock()
	})
	return c
}

func recordOf(t *testing.T, ctx context.Context, srv *kvtest.Server) (*statev1.AgentRecord, bool) {
	t.Helper()
	resp, err := client(t, srv).Get(ctx, state.AgentKey(state.PlaneCtl, state.ControllerInstance))
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Kvs) == 0 {
		return nil, false
	}
	rec := &statev1.AgentRecord{}
	if err := proto.Unmarshal(resp.Kvs[0].Value, rec); err != nil {
		t.Fatal(err)
	}
	return rec, true
}

func valueOf(t *testing.T, ctx context.Context, srv *kvtest.Server, key string) (string, bool) {
	t.Helper()
	resp, err := client(t, srv).Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Kvs) == 0 {
		return "", false
	}
	return string(resp.Kvs[0].Value), true
}

func TestStartRejects(t *testing.T) {
	ctx := t.Context()
	const nowhere = "postgres://x@127.0.0.1:1/x"
	bare := state.Topology{
		Instances: map[string]string{"md-tw-1": "tw"},
	}
	withCtl := bare
	withCtl.Instances = map[string]string{state.ControllerInstance: "tw", "md-tw-1": "tw"}
	planes := map[string]state.Plane{"md-tw-1": state.PlaneMD}
	ready := Config{Topology: withCtl, Planes: planes, DSN: nowhere, Term: state.TermOptions{ID: "a"}}
	noDSN := ready
	noDSN.DSN = ""
	noID := ready
	noID.Term.ID = ""
	negTTL := ready
	negTTL.Term.SessionTTL = -time.Second
	negStale := ready
	negStale.StaleAfter = -time.Second
	missingPlane := ready
	missingPlane.Planes = nil
	for name, cfg := range map[string]Config{
		"empty":          {},
		"no controller":  {Topology: bare, DSN: nowhere, Term: state.TermOptions{ID: "a"}},
		"no store":       noDSN,
		"no id":          noID,
		"negative ttl":   negTTL,
		"negative stale": negStale,
		"missing plane":  missingPlane,
		"empty topology": {DSN: nowhere, Term: state.TermOptions{ID: "a"}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Start(ctx, cfg); err == nil {
				t.Fatal("accepted")
			}
		})
	}
	zero := ready
	if err := zero.validate(); err != nil {
		t.Fatal(err)
	}
}

// Two controllers, one home: the follower stays in Campaign and only the leader writes.
// When the leader stops, the follower is elected and is then the one that writes.
func TestOnlyLeaderWrites(t *testing.T) {
	ctx := t.Context()
	log := testLog(t)
	srv := shared.Take(t)
	topo := topology()
	applyAuth(t, topo, srv)
	key := demand("tw")

	a := startAsync(t, ctx, config(srv, topo, "a", log))
	ac := a.ready(30 * time.Second)
	rec, ok := recordOf(t, ctx, srv)
	if !ok || rec.GetEpoch() != 1 {
		t.Fatalf("leader record %+v present %v", &rec, ok)
	}
	bcfg := config(srv, topo, "b", log)
	bcfg.DSN = kvtest.Named(bcfg.DSN, "b")
	b := startAsync(t, ctx, bcfg)
	until(t, 20*time.Second, "the follower is waiting in Campaign", func() error {
		if !b.waiting() {
			return errors.New("follower returned from Start")
		}
		if !srv.Connected(t, "b") {
			return errors.New("the follower is not connected")
		}
		got, ok := recordOf(t, ctx, srv)
		if !ok || got.GetEpoch() != 1 || got.GetStartedAtNs() != rec.GetStartedAtNs() {
			return fmt.Errorf("record changed: %+v present %v", &got, ok)
		}
		return nil
	})
	waitFresh(t, ac)
	if err := ac.Put(ctx, key, "a"); err != nil {
		t.Fatal(err)
	}
	if !b.waiting() {
		t.Fatal("follower wrote or was elected while the leader held the term")
	}

	a.cancel()
	if err := ac.Wait(); err != nil {
		t.Fatalf("leader stop: %v", err)
	}
	bc := b.ready(30 * time.Second)
	until(t, 20*time.Second, "the follower's record is in place", func() error {
		got, ok := recordOf(t, ctx, srv)
		if !ok || got.GetEpoch() != rec.GetEpoch()+1 {
			return fmt.Errorf("record %+v present %v", &got, ok)
		}
		return nil
	})
	waitFresh(t, bc)
	if err := bc.Put(ctx, key, "b"); err != nil {
		t.Fatal(err)
	}
	if v, ok := valueOf(t, ctx, srv, key); !ok || v != "b" {
		t.Fatalf("demand %q present %v", v, ok)
	}
}

// A newer term ends this one. Later writes fail and change nothing, and Wait returns ErrSuperseded.
func TestSupersededExits(t *testing.T) {
	ctx := t.Context()
	log := testLog(t)
	srv := shared.Take(t)
	topo := topology()
	applyAuth(t, topo, srv)
	p := startAsync(t, ctx, config(srv, topo, t.Name(), log))
	c := p.ready(30 * time.Second)
	waitFresh(t, c)
	twKey := demand("tw")
	if err := c.Put(ctx, twKey, "orig"); err != nil {
		t.Fatal(err)
	}
	srv.TakeOver(t, state.ControllerInstance)
	if err := c.Put(ctx, demand("jp"), "nope"); !errors.Is(err, state.ErrSuperseded) {
		t.Fatalf("jp write: %v", err)
	}
	if _, ok := valueOf(t, ctx, srv, demand("jp")); ok {
		t.Fatal("superseded term wrote jp")
	}
	if err := c.Put(ctx, twKey, "later"); !errors.Is(err, state.ErrSuperseded) {
		t.Fatalf("tw write after the term ended: %v", err)
	}
	if v, ok := valueOf(t, ctx, srv, twKey); !ok || v != "orig" {
		t.Fatalf("tw demand %q present %v", v, ok)
	}
	if err := c.Wait(); !errors.Is(err, state.ErrSuperseded) {
		t.Fatalf("exit: %v", err)
	}
}

// A lost lease ends the term with ErrSessionLost, and writes stop.
func TestSessionLostExits(t *testing.T) {
	ctx := t.Context()
	log := testLog(t)
	srv := shared.Take(t)
	topo := topology()
	applyAuth(t, topo, srv)
	p := startAsync(t, ctx, config(srv, topo, t.Name(), log))
	c := p.ready(30 * time.Second)
	srv.RunOut(t, state.ControllerInstance)
	done := make(chan error, 1)
	go func() { done <- c.Wait() }()
	select {
	case err := <-done:
		if !errors.Is(err, state.ErrSessionLost) {
			t.Fatalf("exit: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("still running after its lease ran out")
	}
	if err := c.Put(ctx, demand("tw"), "x"); !errors.Is(err, state.ErrSessionLost) {
		t.Fatalf("write after session loss: %v", err)
	}
}
