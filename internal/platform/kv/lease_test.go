package kv_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/BullionBear/mftiko/internal/platform/kv"
	"github.com/BullionBear/mftiko/internal/platform/kv/kvtest"
)

func cand(token string, ttl time.Duration) kv.Candidate {
	return kv.Candidate{Inst: "md-1", Token: token, Who: "host:" + token, Record: "/md/md-1/agent", TTL: ttl}
}

func fenced(epoch int64, ops ...kv.Op) kv.Txn {
	return kv.Txn{Fence: &kv.Fence{Inst: "md-1", Epoch: epoch}, Then: ops}
}

func TestLease(t *testing.T) {
	ctx := t.Context()
	s := shared.Take(t)
	c := s.Client(t)
	a, b := cand("a", time.Minute), cand("b", time.Minute)
	record := kv.OpPut(a.Record, "agent")

	if l := must(c.Campaign(ctx, a))(t); l.Epoch != 1 {
		t.Fatalf("first: %+v", l)
	}
	if l := must(c.Campaign(ctx, a))(t); l.Epoch != 1 {
		t.Fatalf("asked again: %+v", l)
	}
	l := must(c.Campaign(ctx, b))(t)
	if l.Epoch != 0 || l.Who != "host:a" || l.Left <= 50*time.Second || l.Left > time.Minute {
		t.Fatalf("held: %+v", l)
	}
	must(c.Txn(ctx, fenced(1, record)))(t)
	if !must(c.Renew(ctx, a))(t) || must(c.Renew(ctx, b))(t) {
		t.Fatal("renewal is the holder's alone")
	}
	if r := must(c.Get(ctx, a.Record))(t); len(r.Kvs) != 1 || r.Revision != 2 {
		t.Fatalf("campaigns and renewals are not revisions: %+v", r)
	}

	// Another's resignation is nothing; the holder's ends the lease and the record with it.
	if err := c.Resign(ctx, b); err != nil {
		t.Fatal(err)
	}
	if err := c.Resign(ctx, a); err != nil {
		t.Fatal(err)
	}
	want(t, c, a.Record, "")
	if must(c.Renew(ctx, a))(t) {
		t.Fatal("renewed after resigning")
	}
	if _, err := c.Txn(ctx, fenced(1, record)); !errors.Is(err, kv.ErrFenced) {
		t.Fatalf("a write after resigning: %v", err)
	}
	if err := c.Resign(ctx, a); err != nil {
		t.Fatal(err)
	}

	if l := must(c.Campaign(ctx, b))(t); l.Epoch != 2 {
		t.Fatalf("next: %+v", l)
	}
	for _, epoch := range []int64{1, 3, 0} {
		if _, err := c.Txn(ctx, fenced(epoch, record)); !errors.Is(err, kv.ErrFenced) {
			t.Fatalf("a write at epoch %d: %v", epoch, err)
		}
	}
	if _, err := c.Txn(ctx, kv.Txn{Fence: &kv.Fence{Inst: "md-2", Epoch: 0}, Then: []kv.Op{record}}); !errors.Is(err, kv.ErrFenced) {
		t.Fatalf("a write for an instance nobody ever led: %v", err)
	}
	must(c.Txn(ctx, fenced(2, record)))(t)

	// The lease runs out: the next reader finds no record, and the old holder can neither write nor renew.
	s.Exec(t, `UPDATE cp.lease SET expires_at = clock_timestamp() - interval '1 second'`)
	rev := must(c.Get(ctx, "/none"))(t).Revision
	want(t, c, b.Record, "")
	if ch := must(c.Changes(ctx, b.Record, "", rev-1))(t); len(ch.Events) != 1 || !ch.Events[0].Deleted {
		t.Fatalf("the record's end is not a change: %+v", ch)
	}
	if _, err := c.Txn(ctx, fenced(2, record)); !errors.Is(err, kv.ErrFenced) {
		t.Fatalf("a write after the lease ran out: %v", err)
	}
	if must(c.Renew(ctx, b))(t) {
		t.Fatal("renewed after the lease ran out")
	}

	// Taking over a lease that ran out and that no reader has cleared yet drops the record too.
	must(c.Campaign(ctx, a))(t)
	must(c.Txn(ctx, fenced(3, record)))(t)
	s.Exec(t, `UPDATE cp.lease SET expires_at = clock_timestamp() - interval '1 second'`)
	if l := must(c.Campaign(ctx, b))(t); l.Epoch != 4 {
		t.Fatalf("takeover: %+v", l)
	}
	want(t, c, a.Record, "")

	for _, bad := range []kv.Candidate{cand("", time.Minute), cand("x", 0)} {
		if _, err := c.Campaign(ctx, bad); err == nil {
			t.Errorf("%+v was taken", bad)
		}
	}
}

// Processes that lose and take a lease all the time never write as an epoch that was replaced (E25-D007), and nobody
// who wants the lease is kept from it by those who write.
func TestFenceHolds(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 4*time.Second)
	defer stop()
	s := shared.Take(t)
	c := must(kv.Open(s.DSN(), kv.Options{MaxConns: 16}))(t)
	t.Cleanup(c.Close)
	const ttl = 3 * time.Millisecond
	var wins, refused, wrote atomic.Int64
	var mu sync.Mutex
	at := map[int64]int64{} // revision -> epoch that wrote it
	var wg sync.WaitGroup
	for p := range 8 {
		wg.Go(func() {
			for n := 0; ctx.Err() == nil; n++ {
				me := cand(fmt.Sprintf("%d.%d", p, n), ttl)
				l, err := c.Campaign(ctx, me)
				if err != nil || l.Epoch == 0 {
					time.Sleep(time.Millisecond)
					continue
				}
				wins.Add(1)
				// Write on without looking at the lease, as a process that was paused would.
				for range 5 + rand.N(20) {
					r, err := c.Txn(ctx, fenced(l.Epoch, kv.OpPut("/md/md-1/x", fmt.Sprint(l.Epoch))))
					switch {
					case errors.Is(err, kv.ErrFenced):
						refused.Add(1)
					case err == nil:
						wrote.Add(1)
						mu.Lock()
						at[r.Revision] = l.Epoch
						mu.Unlock()
					case ctx.Err() == nil:
						t.Error(err)
						return
					}
				}
			}
		})
	}
	wg.Wait()
	var last int64
	for rev := range must(c.Get(t.Context(), "/none"))(t).Revision {
		epoch, ok := at[rev]
		if !ok {
			continue
		}
		if epoch < last {
			t.Fatalf("epoch %d wrote revision %d after epoch %d", epoch, rev, last)
		}
		last = epoch
	}
	t.Logf("%d terms, %d writes, %d refused", wins.Load(), wrote.Load(), refused.Load())
	if wins.Load() < 100 || refused.Load() == 0 {
		t.Errorf("only %d terms and %d refused writes: the test shows nothing", wins.Load(), refused.Load())
	}
}

// After a restore from a backup everything that remembers a revision or an epoch must find them higher (E25-D011).
func TestRaise(t *testing.T) {
	ctx := t.Context()
	s := shared.Take(t)
	c := s.Client(t)
	a := cand("a", time.Minute)
	must(c.Campaign(ctx, a))(t)
	must(c.Txn(ctx, fenced(1, kv.OpPut(a.Record, "agent"), kv.OpPut("/md/md-1/x", "1"))))(t)
	before := must(c.Changes(ctx, "/", kv.PrefixEnd("/"), 0))(t)
	s.Exec(t, `SELECT cp.raise(1000000000)`)
	after := must(c.Changes(ctx, "/", kv.PrefixEnd("/"), before.Revision))(t)
	if after.ID == before.ID || after.Revision != before.Revision+1e9 || after.Compacted != after.Revision {
		t.Fatalf("before %+v\nafter %+v", before, after)
	}
	want(t, c, "/", "/md/md-1/x=1 c2 m2 v1;", kv.WithPrefix())
	if must(c.Renew(ctx, a))(t) {
		t.Fatal("a process from before the restore renewed")
	}
	if l := must(c.Campaign(ctx, cand("b", time.Minute)))(t); l.Epoch != 1e9+2 {
		t.Fatalf("epoch after the restore: %+v", l)
	}
}

// Every role reads and writes what its permissions say, through the functions only (E25-D009).
func TestRoles(t *testing.T) {
	ctx := t.Context()
	s := kvtest.Start(t)
	owner := s.Client(t)
	rng := func(prefix string, write bool) kv.Permission {
		return kv.Permission{Key: prefix, RangeEnd: kv.PrefixEnd(prefix), Write: write}
	}
	roles := []kv.Role{
		{Name: "md-1", Permissions: []kv.Permission{rng("/md/md-1/", false), rng("/md/md-1/ack/", true), {Key: "/md/md-1/agent", Write: true}}},
		{Name: "controller", Permissions: []kv.Permission{rng("/", false), rng("/md/md-1/demand/", true), {Key: "/ctl/agent", Write: true}}},
	}
	s.Apply(t, roles)
	must(owner.Txn(ctx, kv.Txn{Then: []kv.Op{kv.OpPut("/md/md-1/demand/a", "d"), kv.OpPut("/md/md-2/demand/a", "d")}}))(t)

	md, ctl := s.ClientAs(t, "md-1"), s.ClientAs(t, "controller")
	if l := must(md.Campaign(ctx, cand("a", time.Minute)))(t); l.Epoch != 1 {
		t.Fatalf("%+v", l)
	}
	must(md.Txn(ctx, fenced(1, kv.OpPut("/md/md-1/ack/a", "ok"), kv.OpPut("/md/md-1/agent", "me"), kv.OpGet("/md/md-1/", kv.WithPrefix()))))(t)
	want(t, md, "/md/md-1/ack/", "/md/md-1/ack/a=ok c3 m3 v1;", kv.WithPrefix())
	must(ctl.Get(ctx, "/", kv.WithPrefix()))(t)

	denied := func(what string, err error) {
		t.Helper()
		if !errors.Is(err, kv.ErrDenied) {
			t.Errorf("%s: %v", what, err)
		}
	}
	get := func(c *kv.Client, key string, opts ...kv.OpOption) error {
		_, err := c.Get(ctx, key, opts...)
		return err
	}
	txn := func(c *kv.Client, tx kv.Txn) error { _, err := c.Txn(ctx, tx); return err }
	denied("read another instance", get(md, "/md/md-2/", kv.WithPrefix()))
	denied("read a range past its own", get(md, "/md/md-1/", kv.WithRange("/md/md-2/x")))
	denied("read everything", get(md, "/", kv.WithPrefix()))
	denied("read the key its prefix is named after", get(md, "/md/md-1"))
	denied("write what it may only read", txn(md, fenced(1, kv.OpPut("/md/md-1/demand/a", "x"))))
	denied("delete what it may only read", txn(md, fenced(1, kv.OpDelete("/md/md-1/", kv.WithPrefix()))))
	denied("delete a range from its own key on", txn(md, fenced(1, kv.OpDelete("/md/md-1/agent", kv.WithRange("/md/md-1/b")))))
	denied("compare another's key", txn(md, kv.Txn{Fence: &kv.Fence{Inst: "md-1", Epoch: 1}, If: []kv.Cmp{kv.Compare(kv.Version("/md/md-2/x"), "=", 0)}}))
	denied("name another's key in the branch not taken", txn(md, kv.Txn{
		Fence: &kv.Fence{Inst: "md-1", Epoch: 1}, Then: []kv.Op{kv.OpGet("/md/md-1/x")}, Else: []kv.Op{kv.OpGet("/md/md-2/x")},
	}))
	denied("write without a fence", txn(md, kv.Txn{Then: []kv.Op{kv.OpPut("/md/md-1/ack/a", "x")}}))
	denied("write behind another's lease", txn(ctl, fenced(1, kv.OpPut("/md/md-1/demand/a", "x"))))
	_, err := ctl.Campaign(ctx, cand("b", time.Minute))
	denied("campaign as another", err)
	_, err = ctl.Renew(ctx, cand("a", time.Minute))
	denied("renew another's lease", err)
	denied("resign another's lease", ctl.Resign(ctx, cand("a", time.Minute)))
	bad := cand("c", time.Minute)
	bad.Record = "/md/md-1/demand/a"
	_, err = md.Campaign(ctx, bad)
	denied("tie its lease to a key that is not its to write", err)

	conn := must(pgx.Connect(ctx, s.DSNAs("md-1")))(t)
	defer conn.Close(ctx)
	for _, sql := range []string{
		`SELECT * FROM cp.kv`, `SELECT * FROM cp.perm`, `SELECT * FROM accounts`,
		`INSERT INTO cp.perm VALUES ('md-1', '/', '0', true)`, `UPDATE cp.lease SET epoch = 9`,
		`SELECT cp.erase('/md/md-2/demand/a', '', 9)`, `SELECT cp.raise(1)`, `SELECT cp.bump(9)`, `SELECT cp.lock()`, `SELECT cp.expire()`,
		`SET ROLE mftiko`, `CREATE TABLE cp.x (i int)`,
	} {
		if _, err := conn.Exec(ctx, sql); err == nil || !strings.Contains(err.Error(), "permission denied") {
			t.Errorf("%s: %v", sql, err)
		}
	}
	for set, val := range map[string]string{"statement_timeout": "5s", "idle_in_transaction_session_timeout": "5s"} {
		var got string
		if err := conn.QueryRow(ctx, `SELECT current_setting($1)`, set).Scan(&got); err != nil || got != val {
			t.Errorf("%s = %q, %v", set, got, err)
		}
	}
	if c, err := pgx.Connect(ctx, s.DSNWith("md-1", "x")); err == nil {
		c.Close(ctx)
		t.Error("a wrong password was taken")
	}
}

func TestApplyRoles(t *testing.T) {
	ctx := t.Context()
	s := kvtest.Start(t)
	conn := s.Conn(t)
	asked := 0
	password := func(name string) (string, error) { asked++; return kvtest.Password(name), nil }
	read := func(key string) []kv.Permission { return []kv.Permission{{Key: key}} }
	two := []kv.Role{{Name: "b-1", Permissions: read("/b")}, {Name: "a-1", Permissions: read("/a")}}

	got := must(kv.ApplyRoles(ctx, conn, two, password))(t)
	if fmt.Sprint(got) != "[{a-1 true false} {b-1 true false}]" || asked != 2 {
		t.Fatalf("%v, %d passwords", got, asked)
	}
	got = must(kv.ApplyRoles(ctx, conn, two, password))(t)
	if fmt.Sprint(got) != "[{a-1 false false} {b-1 false false}]" || asked != 2 {
		t.Fatalf("again: %v, %d passwords", got, asked)
	}

	// b-1 leaves the deployment: it still logs in, and may do nothing.
	got = must(kv.ApplyRoles(ctx, conn, []kv.Role{{Name: "a-1", Permissions: read("/a2")}}, password))(t)
	if fmt.Sprint(got) != "[{a-1 false false} {b-1 false true}]" {
		t.Fatalf("b-1 is gone: %v", got)
	}
	a, b := s.ClientAs(t, "a-1"), s.ClientAs(t, "b-1")
	must(a.Get(ctx, "/a2"))(t)
	for _, err := range []error{second(a.Get(ctx, "/a")), second(b.Get(ctx, "/b"))} {
		if !errors.Is(err, kv.ErrDenied) {
			t.Errorf("a former permission: %v", err)
		}
	}

	next := strings.Repeat("x", 9)
	if err := kv.SetPassword(ctx, conn, "a-1", next); err != nil {
		t.Fatal(err)
	}
	if c, err := pgx.Connect(ctx, s.DSNAs("a-1")); err == nil {
		c.Close(ctx)
		t.Error("the old password still works")
	}
	c := must(pgx.Connect(ctx, s.DSNWith("a-1", next)))(t)
	c.Close(ctx)

	// Roles the store would not check are refused, and nothing of that run stays.
	s.Exec(t, `CREATE ROLE boss SUPERUSER LOGIN`)
	s.Exec(t, `CREATE ROLE deputy LOGIN IN ROLE mftiko`)
	for _, name := range []string{"boss", "deputy", "mftiko"} {
		if _, err := kv.ApplyRoles(ctx, conn, []kv.Role{{Name: "new-1"}, {Name: name}}, password); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	var n int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM pg_roles WHERE rolname = 'new-1'`).Scan(&n); err != nil || n != 0 {
		t.Errorf("new-1 was left behind: %d, %v", n, err)
	}
	must(a.Get(ctx, "/a2"))(t)
	for _, pw := range []string{"", "naïve", "a\nb"} {
		if _, err := kv.ApplyRoles(ctx, conn, []kv.Role{{Name: "new-1"}}, func(string) (string, error) { return pw, nil }); err == nil {
			t.Errorf("password %q was accepted", pw)
		}
	}
	if _, err := kv.ApplyRoles(ctx, conn, []kv.Role{{Name: strings.Repeat("x", 64)}}, password); err == nil {
		t.Error("a name Postgres would cut was accepted")
	}
}

func second[T any](_ T, err error) error { return err }
