package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/BullionBear/mftiko/internal/platform/kv"
	"github.com/BullionBear/mftiko/internal/platform/kv/kvtest"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

var shared kvtest.Shared

func TestMain(m *testing.M) {
	code := m.Run()
	shared.Close()
	os.Exit(code)
}

// etcdDump is what etcdctl 3.7.2 printed of an etcd that mftiko's last version with one had used: three terms of the
// controller and three agents, a running session, and an instance that was retired in the end.
const etcdDump = "testdata/etcd.json"

const deploy = `{

	"instances": {"controller": "tw", "md-tw-1": "tw", "td-tw-1": "tw", "sts-tw-1": "jp"},
	"planes": {"md-tw-1": "md", "td-tw-1": "td", "sts-tw-1": "sts"}
}`

func do(t *testing.T, s *kvtest.Server, stdin string, args ...string) (string, error) {
	t.Helper()
	dsn := ""
	if s != nil {
		dsn = s.DSN()
	}
	t.Setenv("DATABASE_URL", dsn)
	var out bytes.Buffer
	err := run(t.Context(), args, strings.NewReader(stdin), &out)
	return out.String(), err
}

func ok(t *testing.T, s *kvtest.Server, stdin string, args ...string) string {
	t.Helper()
	out, err := do(t, s, stdin, args...)
	if err != nil {
		t.Fatalf("%v: %v\n%s", args, err, out)
	}
	return out
}

func fails(t *testing.T, s *kvtest.Server, stdin, want string, args ...string) {
	t.Helper()
	if out, err := do(t, s, stdin, args...); err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("%v: %v, want %q\n%s", args, err, want, out)
	}
}

// What etcd held is in the new store as it was: a leader's next epoch, the revisions session_records points at, and the
// incarnations the workers that kept running have.
func TestImport(t *testing.T) {
	ctx := t.Context()
	s := shared.Take(t)
	out := ok(t, nil, "", "import", etcdDump)
	for _, want := range []string{"12 keys in all, at revision 99", "4 instances with an epoch", "4 election and writer keys left out", "1 sts spec", "1 instance retired", "nothing written"} {
		if !strings.Contains(out, want) {
			t.Errorf("no %q in\n%s", want, out)
		}
	}
	// A session that the release before had recorded, and maybe not written to etcd yet.
	conn := s.Conn(t)
	if _, err := conn.Exec(ctx, `
INSERT INTO session_records (id, session_id, sts_instance, spec_bytes, spec_sha256, state, desired_state, created_at)
VALUES (gen_random_uuid(), 'a1b2c3', 'sts-tw-1', '', sha256(''), 'pending', 'running', now())`); err != nil {
		t.Fatal(err)
	}
	fails(t, s, "", "1 rows of session_records are pending", "import", "-apply", etcdDump)
	if _, err := conn.Exec(ctx, `UPDATE session_records SET state = 'created', create_revision = 16`); err != nil {
		t.Fatal(err)
	}
	if out := ok(t, s, "", "import", "-apply", etcdDump); !strings.HasSuffix(out, "imported\n") {
		t.Fatal(out)
	}
	c := s.Client(t)
	all, err := c.Get(ctx, state.Root+"/", kv.WithPrefix())
	if err != nil || all.Revision != 99 || len(all.Kvs) != 12 {
		t.Fatalf("%d keys at %d, %v", len(all.Kvs), all.Revision, err)
	}
	spec, err := c.Get(ctx, state.SessionSpecKey("sts-tw-1", "a1b2c3"))
	if err != nil || len(spec.Kvs) != 1 || spec.Kvs[0].CreateRevision != 16 || spec.Kvs[0].ModRevision != 16 || spec.Kvs[0].Version != 1 {
		t.Fatalf("spec %+v, %v", spec, err)
	}
	inc, err := c.Get(ctx, state.IncarnationKey(state.PlaneSTS, "sts-tw-1", state.WorkerHash("sts/a1b2c3")))
	if err != nil || len(inc.Kvs) != 1 || string(inc.Kvs[0].Value) != "3" || inc.Kvs[0].Version != 3 {
		t.Fatalf("incarnation %+v, %v", inc, err)
	}
	l, err := c.Campaign(ctx, kv.Candidate{Inst: "sts-tw-1", Token: "x", Record: state.AgentKey(state.PlaneSTS, "sts-tw-1"), TTL: time.Minute})
	if err != nil || l.Epoch != 4 {
		t.Fatalf("the epoch after 3 is %+v, %v", l, err)
	}
	if r, err := c.Put(ctx, "/x", "1"); err != nil || r.Revision != 100 {
		t.Fatalf("%+v, %v", r, err)
	}
	fails(t, s, "", "not empty", "import", "-apply", etcdDump)

	out = ok(t, s, "", "get", state.Root+"/")
	for _, want := range []string{
		`{"key":"/mftiko/v1/sts/sts-tw-1/spec/a1b2c3","create_revision":16,"mod_revision":16,"version":1,"value":{"name":"hello","desired_state":"DESIRED_STATE_RUNNING"}}`,
		`"value":"1790000000000000000"`, `"value":{"name":"main","kind":"BinanceUM","enabled":true}`,
	} {
		if !strings.Contains(strings.ReplaceAll(out, `, "`, `,"`), want) {
			t.Errorf("no %s in\n%s", want, out)
		}
	}
	if strings.Contains(out, "c2VhbGVk") || strings.Contains(out, "sealed_credentials") {
		t.Errorf("sealed credentials printed:\n%s", out)
	}
	if out := ok(t, s, "", "get", "-keys", state.Root+"/retired/"); out != state.Root+"/retired/md-tw-1\n" {
		t.Errorf("keys: %q", out)
	}
	fails(t, s, "", "nothing at", "get", "/none")
	out = ok(t, s, "", "status")
	if !strings.Contains(out, "revision 100, 13 keys") || !strings.Contains(out, "sts-tw-1: epoch 4, held by") || !strings.Contains(out, "td-tw-1: epoch 3, nobody\n") {
		t.Errorf("status:\n%s", out)
	}
}

func TestImportRefuses(t *testing.T) {
	b, err := os.ReadFile(etcdDump)
	if err != nil {
		t.Fatal(err)
	}
	// edit is the dump with one key put in place of the first one, or with other changes.
	edit := func(f func(d map[string]any)) string {
		t.Helper()
		var d map[string]any
		dec := json.NewDecoder(bytes.NewReader(b))
		dec.UseNumber()
		if err := dec.Decode(&d); err != nil {
			t.Fatal(err)
		}
		f(d)
		out, err := json.Marshal(d)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(t.TempDir(), "dump.json")
		if err := os.WriteFile(path, out, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	key := func(k string) string {
		return edit(func(d map[string]any) { d["kvs"].([]any)[0].(map[string]any)["key"] = []byte(k) })
	}
	for want, path := range map[string]string{
		"is running: stop every agent": key(state.AgentKey(state.PlaneMD, "md-tw-1")),
		"no key of the control plane":  key("/mftiko/v1/md/md-tw-1/other/x"),
		"\"/mftiko/v2/x\" is no key":   key("/mftiko/v2/x"),
		"not an epoch":                 edit(func(d map[string]any) { d["kvs"].([]any)[0].(map[string]any)["value"] = []byte("7") }),
		"dump without --limit":         edit(func(d map[string]any) { d["count"] = 400 }),
		"no revision":                  edit(func(d map[string]any) { delete(d, "header") }),
	} {
		fails(t, nil, "", want, "import", path)
	}
	text := filepath.Join(t.TempDir(), "x")
	if err := os.WriteFile(text, []byte("Error: context deadline exceeded"), 0o600); err != nil {
		t.Fatal(err)
	}
	fails(t, nil, "", "not the output of etcdctl", "import", text)
	fails(t, nil, "", "is in "+etcdDump+" too", "import", etcdDump, etcdDump)
	fails(t, nil, "", "usage", "import")
}

func TestRolesAndClean(t *testing.T) {
	ctx := t.Context()
	s := kvtest.Start(t)
	secrets := t.TempDir()
	in := filepath.Join(t.TempDir(), "deploy.json")
	if err := os.WriteFile(in, []byte(deploy), 0o600); err != nil {
		t.Fatal(err)
	}
	var printed []kv.Role
	if err := json.Unmarshal([]byte(ok(t, nil, deploy, "roles")), &printed); err != nil || len(printed) != 4 || printed[0].Name != "controller" {
		t.Fatalf("printed %+v, %v", printed, err)
	}
	if err := os.WriteFile(filepath.Join(secrets, "sts-tw-1"), []byte(strings.Repeat("c", 9)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	out := ok(t, s, "", "roles", "-in", in, "-apply", "-secrets", secrets)
	if strings.Count(out, "generated into") != 3 || !strings.Contains(out, "created sts-tw-1, password from "+filepath.Join(secrets, "sts-tw-1")) {
		t.Fatalf("applied:\n%s", out)
	}
	pw, err := os.ReadFile(filepath.Join(secrets, "md-tw-1"))
	if err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Stat(filepath.Join(secrets, "md-tw-1")); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("%v, %v", fi.Mode(), err)
	}
	if strings.Contains(out, strings.TrimSpace(string(pw))) {
		t.Error("a password was printed")
	}
	if out := ok(t, s, "", "roles", "-in", in, "-apply", "-secrets", secrets); out != "" {
		t.Errorf("again:\n%s", out)
	}

	md, err := kv.Open(s.DSNWith("md-tw-1", strings.TrimSpace(string(pw))), kv.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer md.Close()
	record := state.AgentKey(state.PlaneMD, "md-tw-1")
	me := kv.Candidate{Inst: "md-tw-1", Token: "x", Record: record, TTL: time.Minute}
	if l, err := md.Campaign(ctx, me); err != nil || l.Epoch != 1 {
		t.Fatalf("%+v, %v", l, err)
	}
	if _, err := md.Txn(ctx, kv.Txn{Fence: &kv.Fence{Inst: "md-tw-1", Epoch: 1}, Then: []kv.Op{
		kv.OpPut(record, ""), kv.OpPut(state.MDAckKey("md-tw-1", "a1b2c3", "feed/x"), ""),
	}}); err != nil {
		t.Fatal(err)
	}

	// Another password: who is connected stays, and who connects needs the new one.
	fails(t, s, "", "no role that roles -apply made", "passwd", "-secrets", secrets, "nobody")
	if out := ok(t, s, "", "passwd", "-secrets", secrets, "md-tw-1"); strings.Contains(out, strings.TrimSpace(string(pw))) || !strings.HasPrefix(out, "md-tw-1 has a new password") {
		t.Errorf("passwd:\n%s", out)
	}
	next, err := os.ReadFile(filepath.Join(secrets, "md-tw-1"))
	if err != nil || bytes.Equal(next, pw) {
		t.Fatalf("the file has the old password, %v", err)
	}
	if _, err := md.Get(ctx, record); err != nil {
		t.Errorf("connected before: %v", err)
	}
	for _, try := range []struct {
		pw string
		ok bool
	}{{string(pw), false}, {string(next), true}} {
		c, err := kv.Open(s.DSNWith("md-tw-1", strings.TrimSpace(try.pw)), kv.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Get(ctx, record); (err == nil) != try.ok {
			t.Errorf("a new connection: %v, want ok %v", err, try.ok)
		}
		c.Close()
	}

	owner := s.Client(t)
	demand := state.MDDemandKey("md-tw-1", "a1b2c3", "feed/x")
	if _, err := owner.Put(ctx, demand, ""); err != nil {
		t.Fatal(err)
	}
	fails(t, s, "", "is not retired", "clean", "-in", in, "md-tw-1")
	if _, err := owner.Put(ctx, state.RetiredKey("md-tw-1"), "md-tw-1"); err != nil {
		t.Fatal(err)
	}
	fails(t, s, "", "its agent still runs", "clean", "-in", in, "md-tw-1")
	if err := md.Resign(ctx, me); err != nil {
		t.Fatal(err)
	}
	if out := ok(t, s, "", "roles", "-in", in, "-apply", "-secrets", secrets); !strings.Contains(out, "md-tw-1 is retired") {
		t.Errorf("a retired instance:\n%s", out)
	}
	if _, err := md.Get(ctx, state.RetiredKey("md-tw-1")); !errors.Is(err, kv.ErrDenied) {
		t.Errorf("a retired instance reads: %v", err)
	}
	ok(t, s, "", "clean", "-in", in, "md-tw-1")
	if out := ok(t, s, "", "get", "-keys", state.Root+"/"); out != demand+"\n"+state.RetiredKey("md-tw-1")+"\n" {
		t.Errorf("left:\n%s", out)
	}
	if _, err := md.Get(ctx, state.RetiredKey("md-tw-1")); err == nil {
		t.Error("the role still logs in")
	}
	ok(t, s, "", "clean", "-in", in, "md-tw-1")
	if out := ok(t, s, "", "roles", "-in", in, "-apply", "-secrets", secrets); out != "" {
		t.Errorf("the role came back:\n%s", out)
	}
	fails(t, s, "", "not an sts, md or td agent", "clean", "-in", in, "controller")
	fails(t, s, "", "-secrets is required", "roles", "-in", in, "-apply")
	fails(t, s, `{"regions": {}}`, "unknown field", "roles")
}

func TestRestored(t *testing.T) {
	s := shared.Take(t)
	ok(t, s, "", "import", "-apply", etcdDump)
	if out := ok(t, s, "", "restored"); !strings.Contains(out, "revision is now 1000000099") {
		t.Fatal(out)
	}
	if out := ok(t, s, "", "status"); !strings.Contains(out, "controller: epoch 1000000003, nobody") {
		t.Fatal(out)
	}
	fails(t, s, "", "positive", "restored", "-by", "0")
}

func TestUsage(t *testing.T) {
	for _, args := range [][]string{nil, {"nope"}, {"status", "x"}, {"get"}, {"-nope"}, {"roles", "-nope"}, {"clean"}} {
		_, err := do(t, nil, deploy, args...)
		var u usageError
		if !errors.As(err, &u) {
			t.Errorf("%v: %v", args, err)
		}
	}
	fails(t, nil, "", "database URL is empty", "status")
	pass := strings.Repeat("z", 9)
	if _, err := do(t, nil, "", "-database", "postgres://u:"+pass+"@h:notaport/x", "status"); err == nil || strings.Contains(err.Error(), pass) {
		t.Errorf("a bad URL: %v", err)
	}
	if out := ok(t, nil, "", "-version"); out == "" {
		t.Error("no version")
	}
}
