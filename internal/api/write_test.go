package api

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/BullionBear/mftiko/internal/platform/state"
	"github.com/BullionBear/mftiko/internal/platform/state/etcdtest"
)

// sessionSeq is an id source that draws ids, in order, on every allocation: every replica and every request
// draws the same ones, so they collide on purpose.
func sessionSeq(t *testing.T, ids ...string) func() io.Reader {
	t.Helper()
	var b []byte
	for _, id := range ids {
		h, err := hex.DecodeString(id)
		if err != nil || len(h) != 3 {
			t.Fatalf("session id %q", id)
		}
		b = append(b, h...)
	}
	return func() io.Reader { return bytes.NewReader(b) }
}

func apiSeq(ids ...int64) func() io.Reader {
	var b []byte
	for _, id := range ids {
		b = binary.BigEndian.AppendUint64(b, uint64(id))
	}
	return func() io.Reader { return bytes.NewReader(b) }
}

func TestNewIDs(t *testing.T) {
	if id, err := newSessionID(bytes.NewReader([]byte{0xa1, 0xb2, 0xc3})); err != nil || id != "a1b2c3" {
		t.Fatalf("newSessionID = %q, %v", id, err)
	}
	if _, err := newSessionID(bytes.NewReader([]byte{1, 2})); err == nil {
		t.Fatal("short read: no error")
	}
	format := regexp.MustCompile(`^[0-9a-f]{6}$`)
	src := defaultIDs()
	for range 1000 {
		id, err := newSessionID(src)
		if err != nil || !format.MatchString(id) {
			t.Fatalf("newSessionID = %q, %v", id, err)
		}
		api, err := newAPIID(src)
		if err != nil || api < 1 || api > maxAPIID {
			t.Fatalf("newAPIID = %d, %v", api, err)
		}
	}
	all := bytes.Repeat([]byte{0xff}, 8)
	if id, err := newAPIID(bytes.NewReader(all)); err != nil || id != 1<<53-1 {
		t.Fatalf("all ones: %d, %v", id, err)
	}
	// The top 11 bits are dropped; a draw that leaves 0 is drawn again.
	zero := []byte{0xff, 0xe0, 0, 0, 0, 0, 0, 0}
	if id, err := newAPIID(bytes.NewReader(append(zero, 0, 0, 0, 0, 0, 0, 0, 7))); err != nil || id != 7 {
		t.Fatalf("0 then 7: %d, %v", id, err)
	}
	if _, err := newAPIID(bytes.NewReader(zero)); err == nil {
		t.Fatal("only zero, then EOF: no error")
	}
}

func TestAllocate(t *testing.T) {
	draws := func(ids ...string) func() (string, error) {
		return func() (string, error) {
			if len(ids) == 0 {
				return "", errors.New("drawn out")
			}
			id := ids[0]
			ids = ids[1:]
			return id, nil
		}
	}
	never := func(string) bool { return false }

	var tried []string
	id, err := allocate(5, draws("a", "b", "c"), func(id string) bool { return id == "a" }, func(id string) error {
		tried = append(tried, id)
		if id == "b" {
			return fmt.Errorf("%w: b exists", errConflict)
		}
		return nil
	})
	if err != nil || id != "c" || !slices.Equal(tried, []string{"b", "c"}) {
		t.Fatalf("skip a, lose b, take c: %q %v, tried %v", id, err, tried)
	}

	n := 0
	_, err = allocate(5, draws("a", "b", "c", "d", "e", "f"), never, func(string) error {
		n++
		return errConflict
	})
	if !errors.Is(err, errIDsExhausted) || n != 5 {
		t.Fatalf("five conflicts: %v after %d tries", err, n)
	}
	if code, name := problemOf(err); code != http.StatusInternalServerError || name != "internal" {
		t.Fatalf("exhausted is %d %s", code, name)
	}
	_, err = allocate(5, draws("a", "b", "c", "d", "e", "f"), func(string) bool { return true }, func(string) error {
		t.Fatal("tried a taken id")
		return nil
	})
	if !errors.Is(err, errIDsExhausted) {
		t.Fatalf("all taken: %v", err)
	}

	boom := errors.New("boom")
	n = 0
	if _, err := allocate(5, draws("a", "b"), never, func(string) error { n++; return boom }); !errors.Is(err, boom) || n != 1 {
		t.Fatalf("other error: %v after %d tries", err, n)
	}
	if _, err := allocate(5, draws(), never, func(string) error { return nil }); err == nil || errors.Is(err, errIDsExhausted) {
		t.Fatalf("draw error: %v", err)
	}
}

func TestClassify(t *testing.T) {
	unavail := []error{
		rpctypes.ErrNoLeader,
		rpctypes.ErrTimeout,
		rpctypes.ErrTooManyRequests,
		status.Error(codes.Unavailable, "connection refused"),
		status.Error(codes.DeadlineExceeded, "deadline"),
		context.DeadlineExceeded,
		fmt.Errorf("state: txn in tw: %w", rpctypes.ErrTimeoutDueToLeaderFail),
		fmt.Errorf("state: waiting for the dial of jp: %w", context.DeadlineExceeded),
		state.ErrStoreClosed,
	}
	for _, err := range unavail {
		got := classify(err)
		if !errors.Is(got, errRegionUnavailable) || !errors.Is(got, err) {
			t.Errorf("classify(%v) = %v", err, got)
		}
		if code, name := problemOf(got); code != http.StatusServiceUnavailable || name != "region_unavailable" {
			t.Errorf("%v: %d %s", err, code, name)
		}
	}
	other := []error{
		rpctypes.ErrPermissionDenied,
		status.Error(codes.InvalidArgument, "bad"),
		fmt.Errorf("%w: api may not write", state.ErrNotWriter),
		state.ErrBadRange,
		state.ErrBadKey,
		context.Canceled,
		errors.New("anything"),
	}
	for _, err := range other {
		got := classify(err)
		if errors.Is(got, errRegionUnavailable) {
			t.Errorf("classify(%v) = %v, want as is", err, got)
		}
		if code, name := problemOf(got); code != http.StatusInternalServerError || name != "internal" {
			t.Errorf("%v: %d %s", err, code, name)
		}
	}
	if code, name := problemOf(fmt.Errorf("%w: x", errConflict)); code != http.StatusConflict || name != "conflict" {
		t.Errorf("conflict: %d %s", code, name)
	}
	if code, name := problemOf(fmt.Errorf("%w: x", errNotFound)); code != http.StatusNotFound || name != "not_found" {
		t.Errorf("not found: %d %s", code, name)
	}
}

// writeEnv is the store under RBAC, behind a proxy that a test can cut, and a deployment of two regions. Replicas of the
// API run as the api user.
type writeEnv struct {
	server *etcdtest.Server
	proxy  *etcdtest.Proxy
	cfg    Config
	log    *lockedBuf
}

func newWriteEnv(t *testing.T) *writeEnv {
	t.Helper()
	server := etcdtest.Start(t)
	proxy := etcdtest.NewProxy(t, server)
	topo := state.Topology{
		Endpoints: proxy.Endpoints(),
		Instances: map[string]string{
			state.ControllerInstance: "tw",
			"sts-tw-1":               "tw",
			"md-tw-1":                "tw",
			"td-tw-1":                "tw",
			"sts-jp-1":               "jp",
			"md-jp-1":                "jp",
			"td-jp-1":                "jp",
		},
	}
	planes := map[string]state.Plane{
		"sts-tw-1": state.PlaneSTS, "md-tw-1": state.PlaneMD, "td-tw-1": state.PlaneTD,
		"sts-jp-1": state.PlaneSTS, "md-jp-1": state.PlaneMD, "td-jp-1": state.PlaneTD,
	}
	applyAuth(t, topo, planes, server)
	dep, err := json.Marshal(deployment{Topology: topo, Planes: planes})
	if err != nil {
		t.Fatal(err)
	}
	conf, err := json.Marshal(map[string]any{
		"listen":            "127.0.0.1:0",
		"unavailable_after": "2s",
		"allow":             []string{"*"},
	})
	if err != nil {
		t.Fatal(err)
	}
	buf := &lockedBuf{}
	cfg, err := Load(bytes.NewReader(dep), bytes.NewReader(conf), Input{
		EtcdPassword: etcdtest.Password(state.UserAPI),
		CookieKey:    "cookie-key",
		AccountKeys:  testAccountKeys,
		PostgresDSN:  "postgres://mftiko@127.0.0.1:1/mftiko?sslmode=disable",
		Mirror: state.MirrorOptions{
			ProbeInterval: 100 * time.Millisecond,
			MinBackoff:    20 * time.Millisecond,
			MaxBackoff:    200 * time.Millisecond,
		},
		Log: zerolog.New(buf).Level(zerolog.InfoLevel),
	})
	if err != nil {
		t.Fatal(err)
	}
	// Replicas with no ended session are deleted after td_replica_grace (E21-D056).
	// These tests project a replica and then keep using etcd. A mirror kick after the
	// 10s default would remove it. The grace test sets its own clock and grace.
	cfg.TDReplicaGrace = time.Hour
	return &writeEnv{server: server, proxy: proxy, cfg: cfg, log: buf}
}

// replica starts one API process and waits until the store is available to it.
func (e *writeEnv) replica(t *testing.T) *Server {
	t.Helper()
	r := startRunning(t, e.cfg, e.log)
	until(t, 30*time.Second, "the store is available", func() error {
		if r.stopped() {
			return errors.New("server exited")
		}
		if body, _ := r.s.readiness(time.Now()); len(body.UnavailableRegions) != 0 {
			return fmt.Errorf("unavailable: %v", body.UnavailableRegions)
		}
		return nil
	})
	return r.s
}

// cut takes the store away from every replica and waits until s sees that. e.server is still there for the test.
func (e *writeEnv) cut(t *testing.T, s *Server) {
	t.Helper()
	e.proxy.Cut()
	until(t, 15*time.Second, "the store is unavailable", func() error {
		if s.available() {
			return errors.New("still available")
		}
		return nil
	})
}

func (e *writeEnv) restore(t *testing.T, s *Server) {
	t.Helper()
	e.proxy.Restore()
	until(t, 15*time.Second, "the store is back", func() error {
		if !s.available() {
			return errors.New("not yet")
		}
		return nil
	})
}

// seen waits until s's mirror has key.
func seen(t *testing.T, s *Server, key string) {
	t.Helper()
	until(t, 10*time.Second, "mirror has "+key, func() error {
		if v, _ := s.snapshot(); !hasKey(v, key) {
			return errors.New("not yet")
		}
		return nil
	})
}

// snapshot is the mirror's copy, and whether the first list has finished.
func (s *Server) snapshot() (state.View, bool) {
	view, snap := s.observe()
	return view, snap.synced
}

func hasKey(v state.View, key string) bool {
	_, ok := v.Entries[key]
	return ok
}

// get reads key as root, nil if absent.
func (e *writeEnv) get(t *testing.T, key string) *mvccpb.KeyValue {
	t.Helper()
	resp, err := e.server.Client(t).Get(t.Context(), key)
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	if len(resp.Kvs) == 0 {
		return nil
	}
	return resp.Kvs[0]
}

// Two replicas, five requests at once, every one drawing the same five ids in the same order (P8 acceptance): each
// request gets an id of its own, and every spec holds what its creator wrote, never overwritten.
func TestCreateSessionConcurrentReplicas(t *testing.T) {
	e := newWriteEnv(t)
	a, b := e.replica(t), e.replica(t)
	ids := []string{"aaaaaa", "bbbbbb", "cccccc", "dddddd", "eeeeee"}
	a.ids = sessionSeq(t, ids...)
	b.ids = sessionSeq(t, ids...)

	type result struct {
		id, val string
		rev     int64
		err     error
	}
	results := make([]result, 5)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range results {
		s := a
		if i%2 == 1 {
			s = b
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			val := fmt.Sprintf("spec of request %d", i)
			id, rev, err := s.createSession(t.Context(), "sts-tw-1", []byte(val))
			results[i] = result{id, val, rev, err}
		}()
	}
	close(start)
	wg.Wait()

	var got []string
	for i, r := range results {
		if r.err != nil {
			t.Fatalf("request %d: %v", i, r.err)
		}
		got = append(got, r.id)
		kv := e.get(t, state.SessionSpecKey("sts-tw-1", r.id))
		if kv == nil || string(kv.Value) != r.val || kv.Version != 1 || kv.CreateRevision != r.rev {
			t.Errorf("request %d, %s: %+v, want %q at version 1, revision %d", i, r.id, kv, r.val, r.rev)
		}
	}
	slices.Sort(got)
	if !slices.Equal(got, ids) {
		t.Fatalf("ids %v, want each of %v once", got, ids)
	}

	// A sixth request has nothing left to draw from the same five.
	if _, _, err := a.createSession(t.Context(), "sts-tw-1", []byte("sixth")); !errors.Is(err, errIDsExhausted) {
		t.Fatalf("sixth: %v", err)
	}
}

// An id is taken while any key names it: a live spec in another STS instance, a status left
// without a spec, an MD ack. The mirror check skips them; a spec the mirror has not seen yet is
// caught by the create-only txn and given up. Nothing that was there is touched.
func TestCreateSkipsTakenIDs(t *testing.T) {
	e := newWriteEnv(t)
	s := e.replica(t)
	ctx := t.Context()
	before := map[string]string{
		state.SessionSpecKey("sts-tw-1", "aaaaaa"):                             "live spec",
		state.SessionStatusKey("sts-tw-1", "bbbbbb"):                           "status put back after W5",
		state.MDAckKey("md-jp-1", "cccccc", "feed/trade.Binance_Spot_BTCUSDT"): "ack",
		state.TDDemandKey("td-tw-1", "dddddd", 42):                             "demand entry",
		state.AccountKey("td-jp-1", 7):                                         "account 7",
		state.AccountKey("td-tw-1", 8):                                         "account 8",
	}
	for key, val := range before {
		putKey(t, ctx, e.server, key, val)
		seen(t, s, key)
	}

	s.ids = sessionSeq(t, "aaaaaa", "bbbbbb", "cccccc", "dddddd", "eeeeee")
	id, rev, err := s.createSession(ctx, "sts-jp-1", []byte("new"))
	if err != nil || id != "eeeeee" {
		t.Fatalf("createSession = %q, %v; want eeeeee", id, err)
	}
	if kv := e.get(t, state.SessionSpecKey("sts-jp-1", id)); kv == nil || string(kv.Value) != "new" || kv.ModRevision != rev {
		t.Fatalf("new spec: %+v", kv)
	}
	for _, old := range []string{"aaaaaa", "bbbbbb", "cccccc", "dddddd"} {
		if kv := e.get(t, state.SessionSpecKey("sts-jp-1", old)); kv != nil {
			t.Errorf("spec %s written", old)
		}
	}

	// Past the mirror: a spec it has not seen is refused by create-only, and the allocation moves on.
	w := s.st.APIWriter()
	putKey(t, ctx, e.server, state.SessionSpecKey("sts-tw-1", "ffffff"), "raced")
	var tried []string
	id, err = allocate(idAttempts,
		func() (string, error) { return []string{"ffffff", "f0f0f0"}[len(tried)], nil },
		func(string) bool { return false },
		func(id string) error {
			tried = append(tried, id)
			_, err := create(ctx, w, state.SessionSpecKey("sts-tw-1", id), []byte("mine"))
			return err
		})
	if err != nil || id != "f0f0f0" || len(tried) != 2 {
		t.Fatalf("past the mirror: %q, %v, tried %v", id, err, tried)
	}
	for key, val := range before {
		if kv := e.get(t, key); kv == nil || string(kv.Value) != val || kv.Version != 1 {
			t.Errorf("%s: %+v, want %q untouched", key, kv, val)
		}
	}
	if kv := e.get(t, state.SessionSpecKey("sts-tw-1", "ffffff")); string(kv.Value) != "raced" || kv.Version != 1 {
		t.Errorf("raced spec overwritten: %+v", kv)
	}
	if _, _, err := s.createSession(ctx, "td-tw-1", nil); err == nil {
		t.Error("createSession on a TD instance")
	}
}

// casPut, update and deleteIf against etcd, and the scope: the API cannot put a status.
func TestConditionalWrites(t *testing.T) {
	e := newWriteEnv(t)
	s := e.replica(t)
	ctx := t.Context()
	w := s.st.APIWriter()
	key := state.SessionSpecKey("sts-tw-1", "a1b2c3")

	rev, err := create(ctx, w, key, []byte("v1"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := create(ctx, w, key, []byte("again")); !errors.Is(err, errConflict) {
		t.Fatalf("second create: %v", err)
	}
	rev2, err := casPut(ctx, w, key, []byte("v2"), rev)
	if err != nil {
		t.Fatal(err)
	}
	_, err = casPut(ctx, w, key, []byte("stale"), rev)
	if !errors.Is(err, errConflict) {
		t.Fatalf("stale CAS: %v", err)
	}
	if code, name := problemOf(err); code != http.StatusConflict || name != "conflict" {
		t.Fatalf("stale CAS is %d %s", code, name)
	}
	if kv := e.get(t, key); string(kv.Value) != "v2" || kv.ModRevision != rev2 {
		t.Fatalf("after the stale CAS: %+v", kv)
	}

	// update: another write lands between the read and the CAS, so the txn fails and update runs f again on what that
	// failed txn read back.
	var saw []string
	rev3, err := update(ctx, w, key, 3, func(cur *mvccpb.KeyValue) ([]byte, bool, error) {
		saw = append(saw, string(cur.Value))
		if len(saw) == 1 {
			putKey(t, ctx, e.server, key, "v2 by someone else")
		}
		return append(slices.Clone(cur.Value), " + ended"...), true, nil
	})
	if err != nil || !slices.Equal(saw, []string{"v2", "v2 by someone else"}) {
		t.Fatalf("update: %v, saw %q", err, saw)
	}
	if kv := e.get(t, key); string(kv.Value) != "v2 by someone else + ended" || kv.ModRevision != rev3 {
		t.Fatalf("after update: %+v", kv)
	}
	// No change: nothing written, the revision read is returned.
	if r, err := update(ctx, w, key, 3, func(*mvccpb.KeyValue) ([]byte, bool, error) { return nil, false, nil }); err != nil || r != rev3 {
		t.Fatalf("no change: %d, %v; want %d", r, err, rev3)
	}
	// Changed on every attempt: errConflict after them.
	n := 0
	_, err = update(ctx, w, key, 3, func(cur *mvccpb.KeyValue) ([]byte, bool, error) {
		n++
		putKey(t, ctx, e.server, key, fmt.Sprintf("bump %d", n))
		return []byte("lost"), true, nil
	})
	if !errors.Is(err, errConflict) || n != 3 {
		t.Fatalf("always raced: %v after %d", err, n)
	}
	_, err = update(ctx, w, state.SessionSpecKey("sts-tw-1", "000000"), 3, func(cur *mvccpb.KeyValue) ([]byte, bool, error) {
		if cur == nil {
			return nil, false, errNotFound
		}
		return nil, false, nil
	})
	if code, name := problemOf(err); code != http.StatusNotFound || name != "not_found" {
		t.Fatalf("update of nothing: %v, %d %s", err, code, name)
	}

	// W5: spec and status in one txn, on the revisions read.
	status := state.SessionStatusKey("sts-tw-1", "a1b2c3")
	sRev := putKey(t, ctx, e.server, status, "terminal")
	spec := e.get(t, key)
	if _, err := deleteIf(ctx, w, cond{key, spec.ModRevision}, cond{status, sRev - 1}); !errors.Is(err, errConflict) {
		t.Fatalf("stale status: %v", err)
	}
	if e.get(t, key) == nil || e.get(t, status) == nil {
		t.Fatal("a failed delete removed a key")
	}
	if _, err := deleteIf(ctx, w, cond{key, spec.ModRevision}, cond{status, sRev}); err != nil {
		t.Fatal(err)
	}
	if e.get(t, key) != nil || e.get(t, status) != nil {
		t.Fatal("spec or status left")
	}
	if _, err := deleteIf(ctx, w, cond{key, spec.ModRevision}); !errors.Is(err, errConflict) {
		t.Fatalf("delete of a deleted key: %v", err)
	}
	if _, err := casPut(ctx, w, key, []byte("v"), spec.ModRevision); !errors.Is(err, errConflict) {
		t.Fatalf("CAS on a deleted key: %v", err)
	}

	// etcd lets the api user put a status (E10-D040); the scope does not.
	_, err = create(ctx, w, status, []byte("forged"))
	if !errors.Is(err, state.ErrNotWriter) {
		t.Fatalf("status put: %v", err)
	}
	if code, name := problemOf(err); code != http.StatusInternalServerError || name != "internal" {
		t.Fatalf("status put is %d %s", code, name)
	}
	if e.get(t, status) != nil {
		t.Fatal("status written")
	}
}

// With the store cut off, creating is 503 before any write, and a write sent anyway fails as region_unavailable.
func TestStoreUnavailable(t *testing.T) {
	e := newWriteEnv(t)
	s := e.replica(t)
	ctx := t.Context()
	e.cut(t, s)
	if body, code := s.readiness(time.Now()); code != http.StatusServiceUnavailable || !slices.Equal(body.UnavailableRegions, []string{"jp", "tw"}) {
		t.Fatalf("readiness %d %+v", code, body)
	}

	s.ids = sessionSeq(t, "aaaaaa")
	_, _, err := s.createSession(ctx, "sts-jp-1", []byte("x"))
	if !errors.Is(err, errRegionUnavailable) {
		t.Fatalf("create: %v", err)
	}
	if code, name := problemOf(err); code != http.StatusServiceUnavailable || name != "region_unavailable" {
		t.Fatalf("create is %d %s", code, name)
	}

	short, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	_, err = create(short, s.st.APIWriter(), state.SessionSpecKey("sts-jp-1", "bbbbbb"), []byte("x"))
	if !errors.Is(err, errRegionUnavailable) {
		t.Fatalf("txn to a store that is cut off: %v", err)
	}

	e.restore(t, s)
	if kv := e.get(t, state.SessionSpecKey("sts-jp-1", "aaaaaa")); kv != nil {
		t.Fatalf("a spec was written while the store was unavailable: %+v", kv)
	}
	if id, _, err := s.createSession(ctx, "sts-tw-1", []byte("x")); err != nil || id != "aaaaaa" {
		t.Fatalf("create once it is back: %q, %v", id, err)
	}
}
