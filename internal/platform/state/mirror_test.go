package state

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/BullionBear/mftiko/internal/platform/kv"
	"github.com/BullionBear/mftiko/internal/platform/kv/kvtest"
)

const mdPrefix = Root + "/md/md-tw-1/"

// quick makes a mirror of a cut store come back soon.
var quick = MirrorOptions{Poll: 100 * time.Millisecond, MinBackoff: 10 * time.Millisecond, MaxBackoff: 100 * time.Millisecond}

func runMirror(t *testing.T, r Reader, prefix string, opt MirrorOptions) *Mirror {
	t.Helper()
	m, err := NewMirror(r, prefix, opt)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = m.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	return m
}

func waitRev(t *testing.T, m *Mirror, rev int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if err := m.WaitRev(ctx, rev); err != nil {
		t.Fatalf("the mirror is at %d, not at %d: %v", m.Rev(), rev, err)
	}
}

// contents is what a view holds, as text.
func contents(v View) string {
	var b strings.Builder
	for _, k := range slices.Sorted(maps.Keys(v.Entries)) {
		fmt.Fprintf(&b, "%s=%s ", strings.TrimPrefix(k, mdPrefix), v.Entries[k].Value)
	}
	return strings.TrimSpace(b.String())
}

func put(t *testing.T, c *kv.Client, key, val string) int64 {
	t.Helper()
	r, err := c.Put(t.Context(), mdPrefix+key, val)
	if err != nil {
		t.Fatal(err)
	}
	return r.Revision
}

func del(t *testing.T, c *kv.Client, key string) int64 {
	t.Helper()
	r, err := c.Delete(t.Context(), mdPrefix+key)
	if err != nil {
		t.Fatal(err)
	}
	return r.Revision
}

func TestNewMirrorArgs(t *testing.T) {
	r := openStore(t, someInstances(), "postgres://x@127.0.0.1:1/x").Reader()
	for name, f := range map[string]func() (*Mirror, error){
		"no reader": func() (*Mirror, error) { return NewMirror(nil, "/x/", MirrorOptions{}) },
		"no prefix": func() (*Mirror, error) { return NewMirror(r, "", MirrorOptions{}) },
		"negative":  func() (*Mirror, error) { return NewMirror(r, "/x/", MirrorOptions{Poll: -1}) },
	} {
		if _, err := f(); !errors.Is(err, ErrBadOptions) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestMirrorListThenChanges(t *testing.T) {
	s, topo := onShared(t, "md-tw-1", "md-tw-10")
	c := s.Client(t)
	put(t, c, "demand/a", "1")
	put(t, c, "demand/b", "1")
	if _, err := c.Put(t.Context(), Root+"/md/md-tw-10/demand/a", "other"); err != nil {
		t.Fatal(err)
	}
	// The poll is far off: what this sees after the list, a wake-up brought.
	m := runMirror(t, newStore(t, s, topo, "md-tw-1").Reader(), mdPrefix, MirrorOptions{Poll: time.Hour})
	select {
	case <-m.Synced():
	case <-time.After(20 * time.Second):
		t.Fatal("not synced")
	}
	<-m.Notify()
	v, changed := m.Take()
	if contents(v) != "demand/a=1 demand/b=1" || len(changed) != 2 || v.Rev != 4 {
		t.Fatalf("list: %s %v at %d", contents(v), changed, v.Rev)
	}
	if time.Since(m.LastContact()) > 20*time.Second || m.Prefix() != mdPrefix {
		t.Fatalf("contact %s", m.LastContact())
	}

	put(t, c, "demand/a", "2")
	del(t, c, "demand/b")
	waitRev(t, m, put(t, c, "demand/c", "1"))
	v, changed = m.Take()
	if contents(v) != "demand/a=2 demand/c=1" || fmt.Sprint(changed) != fmt.Sprintf("[%[1]sdemand/a %[1]sdemand/b %[1]sdemand/c]", mdPrefix) {
		t.Fatalf("changes: %s %v", contents(v), changed)
	}
	if e, ok := m.Get(mdPrefix + "demand/a"); !ok || e.Version != 2 || e.CreateRevision != 2 || e.ModRevision != 5 {
		t.Fatalf("%+v", e)
	}
	// A change elsewhere moves the revision and signals nothing.
	<-m.Notify()
	r, err := c.Put(t.Context(), Root+"/md/md-tw-10/demand/a", "again")
	if err != nil {
		t.Fatal(err)
	}
	waitRev(t, m, r.Revision)
	select {
	case <-m.Notify():
		t.Fatal("signalled for another prefix")
	default:
	}
	if m.Stats().Lists != 1 {
		t.Fatalf("%+v", m.Stats())
	}
	short, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := m.WaitRev(short, r.Revision+1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting for a revision that never comes: %v", err)
	}
}

// deaf is a reader that nothing wakes.
type deaf struct{ Reader }

func (deaf) Changed() <-chan struct{} { return nil }

func TestMirrorWithoutWakeUps(t *testing.T) {
	s, topo := onShared(t, "md-tw-1")
	c := s.Client(t)
	m := runMirror(t, deaf{newStore(t, s, topo, "md-tw-1").Reader()}, mdPrefix, quick)
	waitRev(t, m, put(t, c, "demand/a", "1"))
	waitRev(t, m, put(t, c, "demand/a", "2"))
	if got := contents(m.Snapshot()); got != "demand/a=2" {
		t.Fatal(got)
	}
}

// Cut off, the copy stays as it was and LastContact with it; back again, it catches up without a list. After an absence
// longer than deletions are remembered, it lists.
func TestMirrorCutOff(t *testing.T) {
	s, topo := onShared(t, "md-tw-1")
	c := s.Client(t)
	p := kvtest.NewProxy(t, s)
	m := runMirror(t, openStore(t, topo, p.DSNAs(s, "md-tw-1")).Reader(), mdPrefix, quick)
	put(t, c, "demand/a", "1")
	waitRev(t, m, put(t, c, "demand/b", "1"))

	p.Cut()
	cut := time.Now()
	del(t, c, "demand/a")
	rev := put(t, c, "demand/c", "1")
	until(t, 10*time.Second, "failed reads", func() error {
		if n := m.Stats().Errors; n < 3 {
			return fmt.Errorf("%d", n)
		}
		return nil
	})
	if got := contents(m.Snapshot()); got != "demand/a=1 demand/b=1" || m.LastContact().After(cut) {
		t.Fatalf("while cut off: %s, contact %s after the cut", got, m.LastContact().Sub(cut))
	}
	p.Restore()
	waitRev(t, m, rev)
	if got := contents(m.Snapshot()); got != "demand/b=1 demand/c=1" || m.Stats().Lists != 1 || !m.LastContact().After(cut) {
		t.Fatalf("back: %s, %+v", got, m.Stats())
	}

	p.Cut()
	rev = del(t, c, "demand/b")
	s.Exec(t, `UPDATE cp.kv SET deleted_at = deleted_at - interval '2 hours' WHERE deleted_at IS NOT NULL`)
	if _, err := c.Get(t.Context(), "/x"); err != nil { // any reader makes the store forget
		t.Fatal(err)
	}
	p.Restore()
	waitRev(t, m, rev)
	if got := contents(m.Snapshot()); got != "demand/c=1" || m.Stats().Lists != 2 {
		t.Fatalf("after a long absence: %s, %+v", got, m.Stats())
	}
}

func TestMirrorServerRestart(t *testing.T) {
	s := kvtest.Start(t)
	topo := topologyOn(t, s, "md-tw-1")
	c := s.Client(t)
	m := runMirror(t, newStore(t, s, topo, "md-tw-1").Reader(), mdPrefix, quick)
	waitRev(t, m, put(t, c, "demand/a", "1"))
	s.Restart(t)
	var rev int64
	until(t, 20*time.Second, "a write after the restart", func() error {
		r, err := c.Put(t.Context(), mdPrefix+"demand/b", "1")
		if err == nil {
			rev = r.Revision
		}
		return err
	})
	waitRev(t, m, rev)
	if got := contents(m.Snapshot()); got != "demand/a=1 demand/b=1" || m.Stats().Lists != 1 {
		t.Fatalf("%s, %+v", got, m.Stats())
	}
}

// The database is restored from a backup behind the mirror's back (E25-D011).
func TestMirrorRestoredStore(t *testing.T) {
	s, topo := onShared(t, "md-tw-1")
	c := s.Client(t)
	m := runMirror(t, newStore(t, s, topo, "md-tw-1").Reader(), mdPrefix, quick)
	put(t, c, "demand/a", "1")
	waitRev(t, m, put(t, c, "demand/b", "new"))
	<-m.Notify()
	m.Take()
	// The backup had neither b nor its revision.
	s.Exec(t, `DELETE FROM cp.kv WHERE key = $1`, mdPrefix+"demand/b")
	s.Exec(t, `UPDATE cp.meta SET rev = 2`)
	s.Exec(t, `SELECT cp.raise(1000000000)`)
	waitRev(t, m, 1000000002)
	v, changed := m.Take()
	if contents(v) != "demand/a=1" || fmt.Sprint(changed) != "["+mdPrefix+"demand/b]" || m.Stats().Lists != 2 {
		t.Fatalf("%s %v %+v", contents(v), changed, m.Stats())
	}
}

// Without that step a store whose revision went back is still noticed, as long as it has not caught up.
func TestMirrorBroken(t *testing.T) {
	m := &Mirror{id: "a", rev: 10}
	for want, ch := range map[string]*kv.Changes{
		"":                    {ID: "a", Revision: 10, Compacted: 10},
		"another store":       {ID: "b", Revision: 11},
		"the revision went":   {ID: "a", Revision: 9},
		"deletions up to 11 ": {ID: "a", Revision: 12, Compacted: 11},
	} {
		if got := m.broken(ch); (got == "") != (want == "") || !strings.HasPrefix(got, want) {
			t.Errorf("%+v: %q, want %q", ch, got, want)
		}
	}
}

// The end of an agent that nobody closed reaches every mirror by itself, within the TTL and a poll.
func TestMirrorSeesAnAgentGo(t *testing.T) {
	ctx := testCtx(t)
	s, topo := onShared(t, "md-tw-1", ControllerInstance)
	p := kvtest.NewProxy(t, s)
	term := campaign(t, ctx, openStore(t, topo, p.DSNAs(s, "md-tw-1")), PlaneMD, "md-tw-1", TermOptions{SessionTTL: testSessionTTL})
	if err := term.PutRecord(ctx, "record"); err != nil {
		t.Fatal(err)
	}
	m := runMirror(t, newStore(t, s, topo, ControllerInstance).Reader(), Root+"/", MirrorOptions{})
	has := func(want bool) func() error {
		return func() error {
			if _, ok := m.Get(AgentKey(PlaneMD, "md-tw-1")); ok != want {
				return fmt.Errorf("record there: %v", ok)
			}
			return nil
		}
	}
	until(t, 10*time.Second, "the record", has(true))
	p.Cut()
	until(t, 10*time.Second, "the record to go", has(false))
}

func TestMirrorRunExits(t *testing.T) {
	s, topo := onShared(t, "md-tw-1")
	st := newStore(t, s, topo, "md-tw-1")
	for name, c := range map[string]struct {
		stop func(cancel func())
		want error
	}{
		"ctx":   {func(cancel func()) { cancel() }, context.Canceled},
		"store": {func(func()) { st.Close() }, ErrStoreClosed},
	} {
		if name == "store" {
			defer st.Close()
		}
		m, err := NewMirror(newStore(t, s, topo, "md-tw-1").Reader(), mdPrefix, MirrorOptions{})
		if name == "store" {
			m, err = NewMirror(st.Reader(), mdPrefix, MirrorOptions{})
		}
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		got := make(chan error, 1)
		go func() { got <- m.Run(ctx) }()
		<-m.Synced()
		c.stop(cancel)
		select {
		case err := <-got:
			if !errors.Is(err, c.want) {
				t.Errorf("%s: %v", name, err)
			}
		case <-time.After(10 * time.Second):
			t.Errorf("%s: still running", name)
		}
		cancel()
		if err := m.Run(ctx); err == nil || !strings.Contains(err.Error(), "twice") {
			t.Errorf("Run again: %v", err)
		}
	}
}

// Writers write, a network breaks and heals, deletions are forgotten: the copy never shows half of a txn and ends up as
// the store is.
func TestMirrorRandomized(t *testing.T) {
	s, topo := onShared(t, "md-tw-1")
	p := kvtest.NewProxy(t, s)
	m := runMirror(t, openStore(t, topo, p.DSNAs(s, "md-tw-1")).Reader(), mdPrefix, quick)
	c := must(kv.Open(s.DSN(), kv.Options{MaxConns: 8}))(t)
	t.Cleanup(c.Close)
	stop := time.Now().Add(5 * time.Second)
	var wg sync.WaitGroup
	for w := range 6 {
		wg.Go(func() {
			for i := 0; time.Now().Before(stop); i++ {
				k := mdPrefix + fmt.Sprintf("k%d", rand.N(20))
				ops := []kv.Op{kv.OpPut(k+"/x", fmt.Sprintf("%d.%d", w, i)), kv.OpPut(k+"/y", fmt.Sprintf("%d.%d", w, i))}
				if rand.N(3) == 0 {
					ops = []kv.Op{kv.OpDelete(k+"/", kv.WithPrefix())}
				}
				if _, err := c.Txn(t.Context(), kv.Txn{Then: ops}); err != nil {
					t.Error(err)
					return
				}
				time.Sleep(rand.N(3 * time.Millisecond))
			}
		})
	}
	wg.Go(func() {
		for i := 0; time.Now().Before(stop); i++ {
			p.Cut()
			time.Sleep(20*time.Millisecond + rand.N(100*time.Millisecond))
			if i%3 == 0 {
				// Forgotten while the mirror is away: it must list again.
				s.Exec(t, `UPDATE cp.kv SET deleted_at = deleted_at - interval '2 hours' WHERE deleted_at IS NOT NULL`)
				s.Exec(t, `SELECT cp.expire()`)
			}
			p.Restore()
			time.Sleep(rand.N(400 * time.Millisecond))
		}
	})
	views := 0
	for time.Now().Before(stop) {
		v := m.Snapshot()
		for k, e := range v.Entries {
			twin := strings.TrimSuffix(k, "x") + "y"
			if strings.HasSuffix(k, "/x") && string(v.Entries[twin].Value) != string(e.Value) {
				t.Fatalf("half a txn at %d: %s=%s, %s=%s", v.Rev, k, e.Value, twin, v.Entries[twin].Value)
			}
		}
		views++
		time.Sleep(time.Millisecond)
	}
	wg.Wait()
	truth, err := c.Get(t.Context(), mdPrefix, kv.WithPrefix())
	if err != nil {
		t.Fatal(err)
	}
	waitRev(t, m, truth.Revision)
	v := m.Snapshot()
	if len(v.Entries) != len(truth.Kvs) {
		t.Fatalf("the copy has %d keys, the store %d", len(v.Entries), len(truth.Kvs))
	}
	for _, k := range truth.Kvs {
		if e := v.Entries[k.Key]; string(e.Value) != string(k.Value) || e.ModRevision != k.ModRevision || e.Version != k.Version || e.CreateRevision != k.CreateRevision {
			t.Fatalf("the copy has %+v, the store %+v", e, k)
		}
	}
	t.Logf("%d views, revision %d, %+v", views, v.Rev, m.Stats())
	if st := m.Stats(); st.Lists < 2 || st.Errors == 0 {
		t.Errorf("nothing went wrong: %+v", st)
	}
}

func must[T any](v T, err error) func(t *testing.T) T {
	return func(t *testing.T) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}
