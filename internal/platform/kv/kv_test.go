package kv_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/BullionBear/mftiko/internal/platform/kv"
	"github.com/BullionBear/mftiko/internal/platform/kv/kvtest"
)

func must[T any](v T, err error) func(t *testing.T) T {
	return func(t *testing.T) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func show(kvs []*kv.KeyValue) string {
	var b strings.Builder
	for _, k := range kvs {
		fmt.Fprintf(&b, "%s=%s c%d m%d v%d;", k.Key, k.Value, k.CreateRevision, k.ModRevision, k.Version)
	}
	return b.String()
}

func want(t *testing.T, c *kv.Client, key, state string, opts ...kv.OpOption) {
	t.Helper()
	if got := show(must(c.Get(t.Context(), key, opts...))(t).Kvs); got != state {
		t.Fatalf("%s\n got %s\nwant %s", key, got, state)
	}
}

// Revisions and versions count as PROTOCOL §3.2 takes them to: a change is one revision, whatever it touches; a key that
// comes back after a deletion is a new one.
func TestRevisions(t *testing.T) {
	ctx := t.Context()
	c := shared.Take(t).Client(t)
	if r := must(c.Get(ctx, "/a/", kv.WithPrefix()))(t); r.Revision != 1 || len(r.Kvs) != 0 {
		t.Fatalf("empty store: %+v", r)
	}
	if r := must(c.Put(ctx, "/a/x", "1"))(t); r.Revision != 2 || !r.Succeeded {
		t.Fatalf("first put: %+v", r)
	}
	must(c.Put(ctx, "/a/x", "2"))(t)
	must(c.Txn(ctx, kv.Txn{Then: []kv.Op{kv.OpPut("/a/y", ""), kv.OpPut("/b", "b"), kv.OpDelete("/none")}}))(t)
	want(t, c, "/a/", "/a/x=2 c2 m3 v2;/a/y= c4 m4 v1;", kv.WithPrefix())
	want(t, c, "/a/x", "/a/x=2 c2 m3 v2;")
	want(t, c, "/a", "")

	if r := must(c.Delete(ctx, "/none"))(t); r.Revision != 4 {
		t.Fatalf("deleting nothing moved the revision to %d", r.Revision)
	}
	if r := must(c.Delete(ctx, "/a/", kv.WithPrefix()))(t); r.Revision != 5 {
		t.Fatalf("a range delete is revision %d", r.Revision)
	}
	want(t, c, "/", "/b=b c4 m4 v1;", kv.WithPrefix())
	must(c.Put(ctx, "/a/x", "again"))(t)
	want(t, c, "/a/x", "/a/x=again c6 m6 v1;")
	want(t, c, "/a/x", "/a/x=again c6 m6 v1;/b=b c4 m4 v1;", kv.WithRange("/c"))
}

// A prefix is its own keys and not its siblings', byte by byte.
func TestRanges(t *testing.T) {
	ctx := t.Context()
	c := shared.Take(t).Client(t)
	for _, k := range []string{"/md/a", "/md/a/", "/md/a/1", "/md/a/~", "/md/a-b/1", "/md/a0", "/md/A/1", "/md/a/é"} {
		must(c.Put(ctx, k, "v"))(t)
	}
	var got []string
	for _, k := range must(c.Get(ctx, "/md/a/", kv.WithPrefix()))(t).Kvs {
		got = append(got, k.Key)
	}
	if fmt.Sprint(got) != "[/md/a/ /md/a/1 /md/a/~ /md/a/é]" {
		t.Fatalf("prefix: %v", got)
	}
	must(c.Delete(ctx, "/md/a"))(t)
	if n := len(must(c.Get(ctx, "/", kv.WithPrefix()))(t).Kvs); n != 7 {
		t.Fatalf("deleting one key left %d", n)
	}
}

func TestCompares(t *testing.T) {
	ctx := t.Context()
	c := shared.Take(t).Client(t)
	must(c.Put(ctx, "/k", "m"))(t) // 2
	must(c.Put(ctx, "/k", "m"))(t) // 3, version 2
	must(c.Put(ctx, "/gone", "x"))(t)
	must(c.Delete(ctx, "/gone"))(t)
	for i, tc := range []struct {
		cmp  kv.Cmp
		want bool
	}{
		{kv.Compare(kv.CreateRevision("/k"), "=", 2), true},
		{kv.Compare(kv.CreateRevision("/k"), "=", int64(3)), false},
		{kv.Compare(kv.ModRevision("/k"), "=", 3), true},
		{kv.Compare(kv.ModRevision("/k"), "<", 3), false},
		{kv.Compare(kv.ModRevision("/k"), ">", 2), true},
		{kv.Compare(kv.Version("/k"), "=", 2), true},
		{kv.Compare(kv.Version("/k"), "!=", 2), false},
		{kv.Compare(kv.Value("/k"), "=", "m"), true},
		{kv.Compare(kv.Value("/k"), "<", "n"), true},
		{kv.Compare(kv.Value("/k"), ">", "n"), false},
		{kv.Compare(kv.Value("/k"), "!=", "m"), false},
		{kv.Compare(kv.CreateRevision("/none"), "=", 0), true},
		{kv.Compare(kv.Version("/none"), "=", 0), true},
		{kv.Compare(kv.Value("/none"), "=", ""), false},
		{kv.Compare(kv.Value("/none"), "!=", "x"), false},
		{kv.Compare(kv.Value("/none"), "<", "x"), false},
		{kv.Compare(kv.CreateRevision("/gone"), "=", 0), true},
		{kv.Compare(kv.Value("/gone"), "=", ""), false},
	} {
		r := must(c.Txn(ctx, kv.Txn{If: []kv.Cmp{tc.cmp}}))(t)
		if r.Succeeded != tc.want || r.Revision != 5 {
			t.Errorf("%d: %+v, want %v at 5", i, r, tc.want)
		}
	}

	r := must(c.Txn(ctx, kv.Txn{
		If:   []kv.Cmp{kv.Compare(kv.Version("/k"), "=", 2), kv.Compare(kv.Version("/none"), "=", 1)},
		Then: []kv.Op{kv.OpPut("/k", "no"), kv.OpDelete("/k")},
		Else: []kv.Op{kv.OpGet("/none"), kv.OpGet("/", kv.WithPrefix()), kv.OpPut("/else", "e"), kv.OpGet("/else")},
	}))(t)
	if r.Succeeded || r.Revision != 6 || len(r.Kvs(0)) != 0 || show(r.Kvs(1)) != "/k=m c2 m3 v2;" || show(r.Kvs(3)) != "/else=e c6 m6 v1;" {
		t.Fatalf("else: %+v", r)
	}
	r = must(c.Txn(ctx, kv.Txn{Then: []kv.Op{kv.OpGet("/k"), kv.OpDelete("/k"), kv.OpGet("/k")}, Else: []kv.Op{kv.OpGet("/k")}}))(t)
	if !r.Succeeded || show(r.Kvs(0)) != "/k=m c2 m3 v2;" || len(r.Kvs(2)) != 0 {
		t.Fatalf("then: %+v", r)
	}
	if _, err := c.Txn(ctx, kv.Txn{If: []kv.Cmp{kv.Version("/k")}}); err == nil {
		t.Fatal("a compare without a comparison went through")
	}
}

func apply(m map[string]string, ch *kv.Changes) {
	for _, ev := range ch.Events {
		if ev.Deleted {
			delete(m, ev.Key)
		} else {
			m[ev.Key] = string(ev.Value)
		}
	}
}

// What changed after a revision is every key's last state, deletions included, as one snapshot.
func TestChanges(t *testing.T) {
	ctx := t.Context()
	s := shared.Take(t)
	c := s.Client(t)
	must(c.Put(ctx, "/p/a", "1"))(t)
	must(c.Put(ctx, "/p/b", "1"))(t)
	must(c.Put(ctx, "/q", "1"))(t)
	read := func(since int64) *kv.Changes {
		t.Helper()
		return must(c.Changes(ctx, "/p/", kv.PrefixEnd("/p/"), since))(t)
	}
	list := read(0)
	if list.Revision != 4 || len(list.Events) != 2 || list.Compacted != 0 || list.ID == "" {
		t.Fatalf("list %+v", list)
	}
	if ch := read(4); len(ch.Events) != 0 || ch.Revision != 4 || ch.ID != list.ID {
		t.Fatalf("nothing changed: %+v", ch)
	}
	must(c.Put(ctx, "/p/a", "2"))(t)
	must(c.Put(ctx, "/p/a", "3"))(t)
	must(c.Delete(ctx, "/p/b"))(t)
	must(c.Put(ctx, "/p/c", "1"))(t)
	must(c.Delete(ctx, "/p/c"))(t)
	copied := map[string]string{}
	apply(copied, list)
	ch := read(4)
	apply(copied, ch)
	if ch.Revision != 9 || len(ch.Events) != 3 || fmt.Sprint(copied) != "map[/p/a:3]" {
		t.Fatalf("%+v %v", ch, copied)
	}
	if ch := read(7); len(ch.Events) != 1 || !ch.Events[0].Deleted || ch.Events[0].ModRevision != 9 {
		t.Fatalf("after 7: %+v", ch)
	}

	// An hour later the deletions are forgotten, and a reader from before them is told so.
	s.Exec(t, `UPDATE cp.kv SET deleted_at = deleted_at - interval '2 hours' WHERE key = '/p/b'`)
	ch = read(9)
	if ch.Compacted != 7 || ch.Revision != 9 || len(ch.Events) != 0 {
		t.Fatalf("after the clean-up: %+v", ch)
	}
	if ch := read(7); len(ch.Events) != 1 || ch.Compacted != 7 {
		t.Fatalf("a reader at 7 misses nothing: %+v", ch)
	}
}

// Readers that follow revisions see every change of concurrent writers, and never half of one (E25-D005). With a
// sequence for the revision this fails.
func TestNoChangeIsMissed(t *testing.T) {
	ctx := t.Context()
	s := shared.Take(t)
	const writers, each = 16, 60
	c := must(kv.Open(s.DSN(), kv.Options{MaxConns: writers}))(t)
	t.Cleanup(c.Close)
	r := s.Client(t)

	var writing atomic.Int64
	writing.Store(writers)
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			defer writing.Add(-1)
			for i := range each {
				// Two keys that always change together, one of which others change too.
				v := fmt.Sprintf("%d.%d", w, i)
				if _, err := c.Txn(ctx, kv.Txn{Then: []kv.Op{kv.OpPut(fmt.Sprintf("/s/%d", w), v), kv.OpPut("/s/last", v)}}); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	seen := map[string]string{}
	var rev int64
	for reads, done := 0, false; !done; reads++ {
		done = writing.Load() == 0
		ch := must(r.Changes(ctx, "/s/", kv.PrefixEnd("/s/"), rev))(t)
		if ch.Revision < rev {
			t.Fatalf("revision went from %d to %d", rev, ch.Revision)
		}
		rev = ch.Revision
		apply(seen, ch)
		if last := seen["/s/last"]; last != "" {
			w, _, _ := strings.Cut(last, ".")
			if seen["/s/"+w] != last {
				t.Fatalf("half a txn at %d: last %s, writer's own %s", rev, last, seen["/s/"+w])
			}
		}
		if done {
			t.Logf("%d reads", reads)
		}
	}
	wg.Wait()
	for w := range writers {
		if got := seen[fmt.Sprintf("/s/%d", w)]; got != fmt.Sprintf("%d.%d", w, each-1) {
			t.Errorf("writer %d: the copy has %q", w, got)
		}
	}
	if rev != 1+writers*each {
		t.Errorf("revision %d after %d txns", rev, writers*each)
	}
}

// A Txn within the caller's transaction commits and rolls back with it, and refuses an isolation level in which it would
// not see the last writer.
func TestTxnInTransaction(t *testing.T) {
	ctx := t.Context()
	s := shared.Take(t)
	c, conn := s.Client(t), s.Conn(t)
	put := kv.Txn{Then: []kv.Op{kv.OpPut("/k", "v")}}

	tx := must(conn.Begin(ctx))(t)
	if r := must(put.In(ctx, tx))(t); r.Revision != 2 {
		t.Fatalf("%+v", r)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if r := must(c.Get(ctx, "/k"))(t); r.Revision != 1 || len(r.Kvs) != 0 {
		t.Fatalf("after the rollback: %+v", r)
	}
	tx = must(conn.Begin(ctx))(t)
	must(put.In(ctx, tx))(t)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	want(t, c, "/k", "/k=v c2 m2 v1;")

	tx = must(conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead}))(t)
	if _, err := put.In(ctx, tx); err == nil || !strings.Contains(err.Error(), "READ COMMITTED") {
		t.Fatalf("repeatable read: %v", err)
	}
	_ = tx.Rollback(ctx)
}

// Changed wakes a reader well before it would poll, and again after the server was away.
func TestChangedWakes(t *testing.T) {
	ctx := t.Context()
	s := kvtest.Start(t)
	c, r := s.Client(t), s.Client(t)
	wake := func(what string, within time.Duration, f func()) {
		t.Helper()
		ch := r.Changed()
		f()
		select {
		case <-ch:
		case <-time.After(within):
			t.Fatalf("%s: nobody woke", what)
		}
	}
	wake("listening", 10*time.Second, func() {})
	wake("a put", 5*time.Second, func() { must(c.Put(ctx, "/k", "1"))(t) })
	s.Stop(t)
	if _, err := r.Get(ctx, "/k"); !kv.Unavailable(err) {
		t.Fatalf("a store that is away: %v", err)
	}
	wake("reconnected", 20*time.Second, func() { s.Restart(t) })
	want(t, r, "/k", "/k=1 c2 m2 v1;")
	wake("a put after the restart", 5*time.Second, func() {
		for {
			_, err := c.Put(ctx, "/k", "2")
			if err == nil {
				return
			}
			if !kv.Unavailable(err) {
				t.Fatal(err)
			}
		}
	})
}

func TestUnavailable(t *testing.T) {
	ctx := t.Context()
	s := shared.Take(t)
	c := s.Client(t)
	must(c.Put(ctx, "/k", "1"))(t)
	short, cancel := context.WithTimeout(ctx, time.Nanosecond)
	defer cancel()
	if _, err := c.Get(short, "/k"); !kv.Unavailable(err) {
		t.Errorf("a timeout: %v", err)
	}
	p := kvtest.NewProxy(t, s)
	cut := must(kv.Open(p.DSN(s), kv.Options{}))(t)
	defer cut.Close()
	must(cut.Get(ctx, "/k"))(t)
	p.Cut()
	if _, err := cut.Get(ctx, "/k"); !kv.Unavailable(err) {
		t.Errorf("a cut connection: %v", err)
	}
	if _, err := cut.Put(ctx, "/k", "2"); !kv.Unavailable(err) {
		t.Errorf("a refused connection: %v", err)
	}
	p.Restore()
	want(t, cut, "/k", "/k=1 c2 m2 v1;")

	c.Close()
	if _, err := c.Get(ctx, "/k"); !errors.Is(err, kv.ErrClosed) || !kv.Unavailable(err) {
		t.Errorf("closed: %v", err)
	}
	select {
	case <-c.Done():
	default:
		t.Error("Done is not closed")
	}
	for _, err := range []error{nil, kv.ErrFenced, kv.ErrDenied, errors.New("x"), context.Canceled} {
		if kv.Unavailable(err) {
			t.Errorf("%v is unavailable", err)
		}
	}
	pass := strings.Repeat("z", 9)
	if _, err := kv.Open("postgres://u:"+pass+"@127.0.0.1:notaport/x", kv.Options{}); !errors.Is(err, kv.ErrBadDSN) || strings.Contains(err.Error(), pass) {
		t.Errorf("a bad DSN: %v", err)
	}
}
