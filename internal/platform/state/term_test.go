package state

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/BullionBear/mftiko/internal/platform/state/etcdtest"
)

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

// onShared is a topology of instances on the shared server.
func onShared(t *testing.T, instances ...string) (*etcdtest.Server, Topology) {
	t.Helper()
	s := shared.Take(t)
	return s, topologyOn(s, instances...)
}

// onPrivate is onShared on a server of the test's own.
func onPrivate(t *testing.T, instances ...string) (*etcdtest.Server, Topology) {
	t.Helper()
	s := etcdtest.Start(t)
	return s, topologyOn(s, instances...)
}

func TestCampaignArgs(t *testing.T) {
	ctx := testCtx(t)
	cl := newStore(t, someInstances(), nil) // never dialled: every case fails before I/O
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
}

func TestCampaignOneLeader(t *testing.T) {
	ctx := testCtx(t)
	_, topo := onShared(t, "md-tw-1")
	type result struct {
		term *Term
		err  error
	}
	results := make(chan result, 2)
	for _, id := range []string{"a", "b"} {
		cl := newStore(t, topo, as(t, topo, "md-tw-1")) // one process each
		go func() {
			term, err := Campaign(ctx, cl, PlaneMD, "md-tw-1", TermOptions{ID: id})
			results <- result{term, err}
		}()
	}
	next := func() result {
		t.Helper()
		select {
		case r := <-results:
			if r.err != nil {
				t.Fatalf("Campaign: %v", r.err)
			}
			t.Cleanup(func() { r.term.Close(context.Background()) })
			return r
		case <-ctx.Done():
			t.Fatal("no candidate elected")
			return result{}
		}
	}

	first := next()
	select {
	case r := <-results:
		t.Fatalf("both candidates elected (epochs %d and %v)", first.term.Epoch(), r)
	case <-time.After(time.Second):
	}
	if !running(first.term) {
		t.Fatalf("leader's term ended: %v", first.term.Err())
	}
	if err := first.term.Close(ctx); err != nil {
		t.Fatal(err)
	}
	second := next()
	if second.term.Epoch() != first.term.Epoch()+1 {
		t.Fatalf("epochs %d then %d", first.term.Epoch(), second.term.Epoch())
	}
}

func TestEpochPersists(t *testing.T) {
	ctx := testCtx(t)
	s, topo := onShared(t, "td-tw-1")
	raw := s.Client(t)
	cl := newStore(t, topo, as(t, topo, "td-tw-1"))
	for want := int64(1); want <= 3; want++ {
		term := campaign(t, ctx, cl, PlaneTD, "td-tw-1", TermOptions{})
		if term.Epoch() != want || term.Plane() != PlaneTD || term.Instance() != "td-tw-1" {
			t.Fatalf("term %s/%s epoch %d, want td/td-tw-1 epoch %d", term.Plane(), term.Instance(), term.Epoch(), want)
		}
		for _, key := range []string{EpochKey(PlaneTD, "td-tw-1"), WriterKey(PlaneTD, "td-tw-1")} {
			kvs := mustGet(t, ctx, raw, key).Kvs
			if len(kvs) != 1 || string(kvs[0].Value) != fmt.Sprintf("%020d", want) || len(kvs[0].Value) != 20 {
				t.Fatalf("%s = %v, want 20-digit %d", key, kvs, want)
			}
			if kvs[0].Lease != 0 {
				t.Fatalf("%s is bound to lease %x", key, kvs[0].Lease)
			}
		}
		if err := term.Close(ctx); err != nil {
			t.Fatal(err)
		}
		if err := term.Close(ctx); err != nil {
			t.Fatalf("second Close: %v", err)
		}
		if !errors.Is(term.Err(), ErrClosed) {
			t.Fatalf("Err after Close = %v", term.Err())
		}
	}
}

func TestCampaignCancelled(t *testing.T) {
	ctx := testCtx(t)
	s, topo := onShared(t, "md-tw-1")
	raw := s.Client(t)
	campaign(t, ctx, newStore(t, topo, as(t, topo, "md-tw-1")), PlaneMD, "md-tw-1", TermOptions{ID: "leader"})

	cctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	if _, err := Campaign(cctx, newStore(t, topo, as(t, topo, "md-tw-1")), PlaneMD, "md-tw-1", TermOptions{ID: "late"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Campaign past its deadline: %v", err)
	}
	// The losing candidate withdrew: only the leader's key is left.
	resp, err := raw.Get(ctx, ElectionPrefix(PlaneMD, "md-tw-1")+"/", clientv3.WithPrefix())
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Kvs) != 1 || string(resp.Kvs[0].Value) != "leader" {
		t.Fatalf("election keys after a cancelled campaign: %v", resp.Kvs)
	}
}

// A lease that is gone before the session notices (default TTL: the next keepalive is seconds away) makes
// Revoke fail with "lease not found"; Close does not report it.
func TestCloseLeaseAlreadyGone(t *testing.T) {
	ctx := testCtx(t)
	s, topo := onShared(t, "md-tw-1")
	raw := s.Client(t)
	term := campaign(t, ctx, newStore(t, topo, as(t, topo, "md-tw-1")), PlaneMD, "md-tw-1", TermOptions{})
	if _, err := raw.Revoke(ctx, term.session.Lease()); err != nil {
		t.Fatal(err)
	}
	if err := term.Close(ctx); err != nil {
		t.Fatalf("Close with the lease already revoked: %v", err)
	}
	if !errors.Is(term.Err(), ErrClosed) && !errors.Is(term.Err(), ErrSessionLost) {
		t.Fatalf("Err = %v", term.Err())
	}
}

// The election key goes between winning and bumping the epoch: the bump's leader compare fails, Campaign
// reports the session lost and takes no epoch.
func TestBumpEpochLeaderLost(t *testing.T) {
	ctx := testCtx(t)
	s, topo := onShared(t, "md-tw-1")
	raw := s.Client(t)
	hooks := &termHooks{beforeEpochTxn: func(term *Term, attempt int) {
		if _, err := raw.Delete(ctx, term.election.Key()); err != nil {
			t.Error(err)
		}
	}}
	if _, err := Campaign(ctx, newStore(t, topo, as(t, topo, "md-tw-1")), PlaneMD, "md-tw-1", TermOptions{ID: "a", hooks: hooks}); !errors.Is(err, ErrSessionLost) {
		t.Fatalf("Campaign after losing the election key: %v, want ErrSessionLost", err)
	}
	for _, key := range []string{EpochKey(PlaneMD, "md-tw-1"), WriterKey(PlaneMD, "md-tw-1")} {
		if kvs := mustGet(t, ctx, raw, key).Kvs; len(kvs) != 0 {
			t.Fatalf("%s written: %v", key, kvs)
		}
	}
}

// The epoch moves between the read and the bump: the bump retries from the new value.
func TestBumpEpochRetry(t *testing.T) {
	ctx := testCtx(t)
	s, topo := onShared(t, "md-tw-1")
	raw := s.Client(t)
	var attempts []int
	hooks := &termHooks{beforeEpochTxn: func(term *Term, attempt int) {
		attempts = append(attempts, attempt)
		if attempt == 0 {
			if _, err := raw.Put(ctx, EpochKey(PlaneMD, "md-tw-1"), formatEpoch(41)); err != nil {
				t.Error(err)
			}
		}
	}}
	term := campaign(t, ctx, newStore(t, topo, as(t, topo, "md-tw-1")), PlaneMD, "md-tw-1", TermOptions{hooks: hooks})
	if term.Epoch() != 42 || !slices.Equal(attempts, []int{0, 1}) {
		t.Fatalf("epoch %d after attempts %v, want 42 after [0 1]", term.Epoch(), attempts)
	}
	if kvs := mustGet(t, ctx, raw, EpochKey(PlaneMD, "md-tw-1")).Kvs; string(kvs[0].Value) != formatEpoch(42) {
		t.Fatalf("stored epoch %s", kvs[0].Value)
	}
}

// The epoch keeps moving: the bump gives up after epochAttempts and the candidate does not take office.
func TestBumpEpochGivesUp(t *testing.T) {
	ctx := testCtx(t)
	s, topo := onShared(t, "md-tw-1")
	raw := s.Client(t)
	calls := 0
	hooks := &termHooks{beforeEpochTxn: func(term *Term, attempt int) {
		calls++
		if _, err := raw.Put(ctx, EpochKey(PlaneMD, "md-tw-1"), formatEpoch(int64(100+attempt))); err != nil {
			t.Error(err)
		}
	}}
	if _, err := Campaign(ctx, newStore(t, topo, as(t, topo, "md-tw-1")), PlaneMD, "md-tw-1", TermOptions{ID: "a", hooks: hooks}); !errors.Is(err, ErrSuperseded) {
		t.Fatalf("Campaign with a moving epoch: %v, want ErrSuperseded", err)
	}
	if calls != epochAttempts {
		t.Fatalf("%d attempts, want %d", calls, epochAttempts)
	}
	if kvs := mustGet(t, ctx, raw, WriterKey(PlaneMD, "md-tw-1")).Kvs; len(kvs) != 0 {
		t.Fatal("writer key taken without an epoch")
	}
}

func TestSessionLost(t *testing.T) {
	ctx := testCtx(t)
	s, topo := onPrivate(t, "sts-tw-1") // a non-default session TTL
	raw := s.Client(t)
	term := campaign(t, ctx, newStore(t, topo, as(t, topo, "sts-tw-1")), PlaneSTS, "sts-tw-1", TermOptions{SessionTTL: testSessionTTL})
	if !running(term) {
		t.Fatalf("fresh term not running: %v", term.Err())
	}

	if _, err := raw.Revoke(ctx, term.session.Lease()); err != nil {
		t.Fatal(err)
	}
	waitDone(t, term, 15*time.Second)
	if !errors.Is(term.Err(), ErrSessionLost) {
		t.Fatalf("Err = %v, want ErrSessionLost", term.Err())
	}
	if err := term.Close(ctx); err != nil {
		t.Fatalf("Close after session lost: %v", err)
	}
	if !errors.Is(term.Err(), ErrSessionLost) {
		t.Fatalf("Close replaced the first cause: %v", term.Err())
	}
}

// E01-D013: the deadline is two thirds of the server TTL after the response, on the duration, so a 2s TTL
// does not collapse to the full TTL the way integer seconds would (2/3 == 0).
func TestKeepaliveDeadline(t *testing.T) {
	at := time.Now()
	for _, ttl := range []int64{2, 15} {
		got := keepaliveDeadline(at, ttl)
		d := time.Duration(ttl) * time.Second
		want := at.Add(d - d/3)
		if !got.Equal(want) {
			t.Fatalf("ttl %ds: %s, want %s", ttl, got.Sub(at), want.Sub(at))
		}
		if got.Sub(at) >= d || got.Sub(at) <= d/2 {
			t.Fatalf("ttl %ds: deadline %s is not inside (TTL/2, TTL)", ttl, got.Sub(at))
		}
	}
}

// E01-D016: several TTLs of ordinary renewal must not end the term. The window is the bound; it is polled.
func TestKeepaliveRenewalDoesNotEndTerm(t *testing.T) {
	ctx := testCtx(t)
	s, topo := onPrivate(t, "md-tw-1")
	raw := s.Client(t)
	term := campaign(t, ctx, newStore(t, topo, as(t, topo, "md-tw-1")), PlaneMD, "md-tw-1", TermOptions{SessionTTL: testSessionTTL})
	key := term.election.Key()
	during(t, 3*testSessionTTL, "the term stays up while keepalive renews", func() error {
		if !running(term) {
			return fmt.Errorf("term ended: %v", term.Err())
		}
		kvs := mustGet(t, ctx, raw, key).Kvs
		if len(kvs) != 1 || kvs[0].Lease != int64(term.session.Lease()) {
			return fmt.Errorf("election key %v, want it on the session lease", kvs)
		}
		return nil
	})
}

func TestParseEpoch(t *testing.T) {
	for _, v := range []string{"", "1", "-0000000000000000001", "0000000000000000000x", "99999999999999999999"} {
		if _, err := parseEpoch([]byte(v)); err == nil {
			t.Errorf("parseEpoch(%q) accepted", v)
		}
	}
	if e, err := parseEpoch([]byte(formatEpoch(42))); err != nil || e != 42 {
		t.Errorf("round trip: %d, %v", e, err)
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

// The writer key (W2 step 3): taken over from a smaller epoch, and never shared with or taken from an equal or larger
// one. An equal one is another term's: epochs were not unique, because the epoch key was lost or restored.
func TestFence(t *testing.T) {
	for name, c := range map[string]struct {
		held string // the writer key before the campaign, which gets epoch 1
		want error
	}{
		"absent":  {"", nil},
		"smaller": {formatEpoch(0), nil},
		"equal":   {formatEpoch(1), ErrSuperseded},
		"larger":  {formatEpoch(2), ErrSuperseded},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := testCtx(t)
			s, topo := onShared(t, "md-tw-1")
			raw, key := s.Client(t), WriterKey(PlaneMD, "md-tw-1")
			if c.held != "" {
				if _, err := raw.Put(ctx, key, c.held); err != nil {
					t.Fatal(err)
				}
			}
			term, err := Campaign(ctx, newStore(t, topo, as(t, topo, "md-tw-1")), PlaneMD, "md-tw-1", TermOptions{ID: "a"})
			kv := mustGet(t, ctx, raw, key).Kvs[0]
			if c.want != nil {
				if !errors.Is(err, c.want) || string(kv.Value) != c.held {
					t.Fatalf("Campaign: %v, writer %q", err, kv.Value)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer term.Close(ctx)
			if string(kv.Value) != formatEpoch(term.Epoch()) || kv.ModRevision != term.writerRev {
				t.Fatalf("writer %q at %d; the term has epoch %d at %d", kv.Value, kv.ModRevision, term.Epoch(), term.writerRev)
			}
		})
	}
}
