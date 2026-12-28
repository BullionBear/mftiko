package state

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/BullionBear/mftiko/internal/platform/kv"
	"github.com/BullionBear/mftiko/internal/platform/kv/kvtest"
)

// testSessionTTL is short enough to wait out and long enough for a busy machine to renew in.
const testSessionTTL = 2 * time.Second

// campaign wins (p, inst) or fails the test, and closes the term when the test ends.
func campaign(t *testing.T, ctx context.Context, cl *Store, p Plane, inst string, opt TermOptions) *Term {
	t.Helper()
	if opt.ID == "" {
		opt.ID = t.Name()
	}
	term, err := Campaign(ctx, cl, p, inst, opt)
	if err != nil {
		t.Fatalf("Campaign(%s/%s): %v", p, inst, err)
	}
	t.Cleanup(func() { term.Close(context.Background()) })
	return term
}

// waitDone waits for the term to end, or fails the test.
func waitDone(t *testing.T, term *Term, within time.Duration) {
	t.Helper()
	timer := time.NewTimer(within)
	defer timer.Stop()
	select {
	case <-term.Done():
	case <-timer.C:
		t.Fatalf("term still running after %s", within)
	}
}

func running(term *Term) bool {
	select {
	case <-term.Done():
		return false
	default:
		return term.Err() == nil
	}
}

func TestCampaignArgs(t *testing.T) {
	ctx := testCtx(t)
	cl := openStore(t, someInstances(), "postgres://x@127.0.0.1:1/x") // never dialled: every case fails before I/O
	for name, c := range map[string]struct {
		p    Plane
		inst string
		opt  TermOptions
		want error
	}{
		"unknown plane":          {"xx", "md-tw-1", TermOptions{ID: "a"}, ErrUnknownPlane},
		"controller, other name": {PlaneCtl, "ctl-tw-1", TermOptions{ID: "a"}, ErrNotController},
		"no ID":                  {PlaneMD, "md-tw-1", TermOptions{}, ErrBadOptions},
		"negative TTL":           {PlaneMD, "md-tw-1", TermOptions{ID: "a", SessionTTL: -time.Second}, ErrBadOptions},
		"unknown instance":       {PlaneMD, "md-kr-1", TermOptions{ID: "a"}, ErrUnknownInstance},
	} {
		if _, err := Campaign(ctx, cl, c.p, c.inst, c.opt); !errors.Is(err, c.want) {
			t.Errorf("%s: %v, want %v", name, err, c.want)
		}
	}
	// A store that is away is the caller's to report, at once.
	if _, err := Campaign(ctx, cl, PlaneMD, "md-tw-1", TermOptions{ID: "a"}); !kv.Unavailable(err) {
		t.Errorf("nothing listens: %v", err)
	}
}

// Of two candidates one leads; when it closes the other follows at once, with the next epoch.
func TestCampaignOneLeader(t *testing.T) {
	ctx := testCtx(t)
	s, topo := onShared(t, "md-tw-1")
	first := campaign(t, ctx, newStore(t, s, topo, "md-tw-1"), PlaneMD, "md-tw-1", TermOptions{ID: "a"})
	if err := first.PutRecord(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	type result struct {
		term *Term
		err  error
	}
	results := make(chan result, 1)
	cl := newStore(t, s, topo, "md-tw-1")
	go func() {
		term, err := Campaign(ctx, cl, PlaneMD, "md-tw-1", TermOptions{ID: "b"})
		results <- result{term, err}
	}()
	select {
	case r := <-results:
		t.Fatalf("both candidates lead: %+v", r)
	case <-time.After(1500 * time.Millisecond):
	}
	if !running(first) {
		t.Fatalf("leader's term ended: %v", first.Err())
	}
	if err := first.Close(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-results:
		if r.err != nil {
			t.Fatal(r.err)
		}
		defer r.term.Close(ctx)
		if first.Epoch() != 1 || r.term.Epoch() != 2 {
			t.Fatalf("epochs %d then %d", first.Epoch(), r.term.Epoch())
		}
	case <-ctx.Done():
		t.Fatal("the second candidate never led")
	}
}

func TestEpochPersists(t *testing.T) {
	ctx := testCtx(t)
	s, topo := onShared(t, "td-tw-1")
	cl := newStore(t, s, topo, "td-tw-1")
	for want := int64(1); want <= 3; want++ {
		term := campaign(t, ctx, cl, PlaneTD, "td-tw-1", TermOptions{})
		if term.Epoch() != want || term.Plane() != PlaneTD || term.Instance() != "td-tw-1" {
			t.Fatalf("term %s/%s epoch %d, want td/td-tw-1 epoch %d", term.Plane(), term.Instance(), term.Epoch(), want)
		}
		for range 2 {
			if err := term.Close(ctx); err != nil {
				t.Fatal(err)
			}
		}
		if !errors.Is(term.Err(), ErrClosed) {
			t.Fatalf("Err after Close = %v", term.Err())
		}
	}
}

// A candidate that gives up while another leads leaves the leader alone, and one whose ctx ends as it wins holds nothing.
func TestCampaignCancelled(t *testing.T) {
	ctx := testCtx(t)
	s, topo := onShared(t, "md-tw-1")
	leader := campaign(t, ctx, newStore(t, s, topo, "md-tw-1"), PlaneMD, "md-tw-1", TermOptions{ID: "leader"})
	cctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	if _, err := Campaign(cctx, newStore(t, s, topo, "md-tw-1"), PlaneMD, "md-tw-1", TermOptions{ID: "late"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Campaign past its deadline: %v", err)
	}
	if err := leader.Put(ctx, WorkerStatusKey(PlaneMD, "md-tw-1", "h"), "x"); err != nil {
		t.Fatalf("the leader after a candidate gave up: %v", err)
	}
	if err := leader.Close(ctx); err != nil {
		t.Fatal(err)
	}
	for range 20 {
		cctx, cancel := context.WithTimeout(ctx, time.Millisecond)
		cl := newStore(t, s, topo, "md-tw-1")
		term, err := Campaign(cctx, cl, PlaneMD, "md-tw-1", TermOptions{ID: "hasty"})
		cancel()
		if err == nil {
			term.Close(ctx)
		}
		cl.Close()
	}
	cctx, cancel = context.WithTimeout(ctx, 5*time.Second) // well within a TTL: nobody holds it
	defer cancel()
	campaign(t, cctx, newStore(t, s, topo, "md-tw-1"), PlaneMD, "md-tw-1", TermOptions{})
}

// The lease ran out or is another's: the next renewal finds out and ends the term, without a write.
func TestSessionLost(t *testing.T) {
	ctx := testCtx(t)
	for name, lose := range map[string]func(*kvtest.Server, testing.TB, string){"taken over": (*kvtest.Server).TakeOver, "ran out": (*kvtest.Server).RunOut} {
		t.Run(name, func(t *testing.T) {
			s, topo := onShared(t, "sts-tw-1")
			term := campaign(t, ctx, newStore(t, s, topo, "sts-tw-1"), PlaneSTS, "sts-tw-1", TermOptions{SessionTTL: testSessionTTL})
			lose(s, t, "sts-tw-1")
			if _, err := s.Client(t).Get(ctx, "/x"); err != nil { // any reader clears a lease that ran out
				t.Fatal(err)
			}
			waitDone(t, term, 15*time.Second)
			if !errors.Is(term.Err(), ErrSessionLost) {
				t.Fatalf("Err = %v, want ErrSessionLost", term.Err())
			}
			if err := term.Put(ctx, SessionStatusKey("sts-tw-1", "a"), "x"); !errors.Is(err, ErrSessionLost) {
				t.Fatalf("a write after it: %v", err)
			}
			if err := term.Close(ctx); err != nil {
				t.Fatalf("Close after the lease was lost: %v", err)
			}
			if !errors.Is(term.Err(), ErrSessionLost) {
				t.Fatalf("Close replaced the first cause: %v", term.Err())
			}
		})
	}
}

// Cut off from the store, a term ends before its lease runs out there (E01-D013), so that a new leader never overlaps
// with it.
func TestTermEndsBeforeItsLease(t *testing.T) {
	ctx := testCtx(t)
	s, topo := onShared(t, "td-tw-1")
	p := kvtest.NewProxy(t, s)
	const ttl = 3 * time.Second
	term := campaign(t, ctx, openStore(t, topo, p.DSNAs(s, "td-tw-1")), PlaneTD, "td-tw-1", TermOptions{ID: "a", SessionTTL: ttl})
	p.Cut()
	next, err := Campaign(ctx, newStore(t, s, topo, "td-tw-1"), PlaneTD, "td-tw-1", TermOptions{ID: "b"})
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close(ctx)
	if running(term) {
		t.Fatal("two terms at once")
	}
	if !errors.Is(term.Err(), ErrSessionLost) || next.Epoch() != term.Epoch()+1 {
		t.Fatalf("a ended with %v; epochs %d, %d", term.Err(), term.Epoch(), next.Epoch())
	}
}

// A shorter cut costs nothing, and several TTLs of ordinary renewal do not either (E01-D016).
func TestTermOutlivesAShortCut(t *testing.T) {
	ctx := testCtx(t)
	s, topo := onShared(t, "md-tw-1")
	p := kvtest.NewProxy(t, s)
	const ttl = 3 * time.Second
	term := campaign(t, ctx, openStore(t, topo, p.DSNAs(s, "md-tw-1")), PlaneMD, "md-tw-1", TermOptions{SessionTTL: ttl})
	if err := term.PutRecord(ctx, "record"); err != nil {
		t.Fatal(err)
	}
	raw := s.Client(t)
	p.Cut()
	time.Sleep(ttl / 4)
	p.Restore()
	during(t, 2*ttl, "the term stays up while it is renewed", func() error {
		if !running(term) {
			return fmt.Errorf("term ended: %v", term.Err())
		}
		if _, ok := valueOf(t, ctx, raw, AgentKey(PlaneMD, "md-tw-1")); !ok {
			return errors.New("the record is gone")
		}
		return nil
	})
}

// The deadline is two thirds of the TTL after the renewal was sent.
func TestRenewDeadline(t *testing.T) {
	at := time.Now()
	for _, ttl := range []time.Duration{2 * time.Second, 15 * time.Second} {
		got := renewDeadline(at, ttl)
		if got.Sub(at) >= ttl || got.Sub(at) <= ttl/2 {
			t.Fatalf("ttl %s: deadline %s is not inside (TTL/2, TTL)", ttl, got.Sub(at))
		}
	}
}

// end keeps the first cause; bind on an ended term hands out a context that is already cancelled.
func TestEndAndBind(t *testing.T) {
	term := &Term{done: make(chan struct{})}
	term.ctx, term.cancel = context.WithCancel(context.Background())

	ctx, release := term.bind(context.Background())
	if ctx.Err() != nil {
		t.Fatal("bound context cancelled while the term runs")
	}
	term.end(ErrSessionLost)
	term.end(ErrSuperseded)
	if !errors.Is(term.Err(), ErrSessionLost) || errors.Is(term.Err(), ErrSuperseded) {
		t.Fatalf("Err = %v, want the first cause", term.Err())
	}
	select {
	case <-term.Done():
	default:
		t.Fatal("Done open after end")
	}
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("bound context not cancelled when the term ended")
	}
	release()

	for range 100 {
		ctx, release := term.bind(context.Background())
		if ctx.Err() == nil {
			t.Fatal("bind on an ended term returned a live context")
		}
		release()
	}
}

// The AgentRecord goes with the lease; the acks and WorkerStatus the agent writes do not (W7).
func TestPutRecord(t *testing.T) {
	ctx := testCtx(t)
	s, topo := onShared(t, "md-tw-1", ControllerInstance)
	raw := s.Client(t)
	worker, ack := WorkerStatusKey(PlaneMD, "md-tw-1", WorkerHash("md/BinanceUM/default/1")), MDAckKey("md-tw-1", "a1b2c3", "feed/trade.BinanceUM_Perp_BTCUSDT")
	start := func(id string, ttl time.Duration) *Term {
		t.Helper()
		term := campaign(t, ctx, newStore(t, s, topo, "md-tw-1"), PlaneMD, "md-tw-1", TermOptions{ID: id, SessionTTL: ttl})
		if err := term.PutRecord(ctx, id); err != nil {
			t.Fatal(err)
		}
		return term
	}
	record := func() string {
		t.Helper()
		v, _ := valueOf(t, ctx, raw, AgentKey(PlaneMD, "md-tw-1"))
		return v
	}

	a := start("a", 0)
	for k, v := range map[string]string{worker: "RUNNING", ack: "READY"} {
		if err := a.Put(ctx, k, v); err != nil {
			t.Fatal(err)
		}
	}
	if record() != "a" {
		t.Fatal("no record")
	}
	if err := a.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if v := record(); v != "" {
		t.Fatalf("the record %q outlived the term's Close", v)
	}
	if err := a.PutRecord(ctx, "again"); !errors.Is(err, ErrClosed) {
		t.Fatalf("PutRecord after Close: %v", err)
	}

	// A new agent takes over from one that has not noticed; that one closing later does not touch the new record.
	b := start("b", 0)
	s.RunOut(t, "md-tw-1")
	c := start("c", 0)
	if err := b.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if v := record(); v != "c" {
		t.Fatalf("record %q after b closed, want c's", v)
	}
	if err := c.Close(ctx); err != nil {
		t.Fatal(err)
	}

	// A superseded term's record goes, though its process lingers and never closes it.
	d := start("d", testSessionTTL)
	s.RunOut(t, "md-tw-1")
	if err := d.Put(ctx, worker, "x"); err != nil && !errors.Is(err, ErrSuperseded) {
		t.Fatal(err)
	}
	until(t, 10*time.Second, "the record to go", func() error {
		if v := record(); v != "" {
			return fmt.Errorf("still %q", v)
		}
		return nil
	})
	for k := range map[string]string{worker: "", ack: ""} {
		if _, ok := valueOf(t, ctx, raw, k); !ok {
			t.Errorf("%s went with an agent", k)
		}
	}

	ctl := campaign(t, ctx, newStore(t, s, topo, ControllerInstance), PlaneCtl, ControllerInstance, TermOptions{})
	if err := ctl.PutRecord(ctx, "ctl"); err != nil {
		t.Fatal(err)
	}
	if v, _ := valueOf(t, ctx, raw, AgentKey(PlaneCtl, ControllerInstance)); v != "ctl" {
		t.Fatalf("the controller's record: %q", v)
	}
}
