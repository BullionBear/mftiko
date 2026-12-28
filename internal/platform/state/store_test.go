package state

import (
	"context"
	"errors"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/BullionBear/mftiko/internal/platform/state/etcdtest"
)

// testTimeout bounds every integration test; generous so a slow -race run does not flake.
const testTimeout = 60 * time.Second

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	t.Cleanup(cancel)
	return ctx
}

func mustGet(t *testing.T, ctx context.Context, c *clientv3.Client, key string) *clientv3.GetResponse {
	t.Helper()
	resp, err := c.Get(ctx, key)
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	return resp
}

// topologyOn is a topology on s, with every instance in region tw.
func topologyOn(s *etcdtest.Server, instances ...string) Topology {
	m := map[string]string{}
	for _, inst := range instances {
		m[inst] = "tw"
	}
	return Topology{Endpoints: s.Endpoints(), Instances: m}
}

func newStore(t *testing.T, topo Topology, dial DialFunc) *Store {
	t.Helper()
	st, err := NewStore(topo, dial)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

// No etcd needed: nothing is dialled until the store is used, and then once.
func TestStoreLazy(t *testing.T) {
	ctx := testCtx(t)
	dials := 0
	st := newStore(t, someInstances(), func(eps []string) (*clientv3.Client, error) {
		dials++
		return DefaultDial(eps) // nothing listens: a dial without credentials does not wait
	})
	if dials != 0 {
		t.Fatalf("%d dials before any use", dials)
	}
	for range 3 {
		if _, err := st.Reader(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if dials != 1 {
		t.Fatalf("%d dials, want 1", dials)
	}

	cp := st.Topology()
	cp.Instances["md-jp-1"], cp.Endpoints[0] = "tw", "x"
	if r, _ := st.Topology().RegionOf("md-jp-1"); r != "jp" || st.Topology().Endpoints[0] == "x" {
		t.Fatal("Topology() exposed the store's own copy")
	}

	for range 2 {
		if err := st.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st.Reader(ctx); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("Reader after Close: %v", err)
	}
}

func TestNewStoreRejects(t *testing.T) {
	if _, err := NewStore(Topology{}, nil); !errors.Is(err, ErrBadTopology) {
		t.Errorf("empty topology: %v", err)
	}
}

// A caller waits for a dial in progress only as long as its own ctx, and the next caller shares that dial.
func TestReaderWaitsForItsCtx(t *testing.T) {
	release := make(chan struct{})
	dials := make(chan struct{}, 2)
	st := newStore(t, someInstances(), func(eps []string) (*clientv3.Client, error) {
		dials <- struct{}{}
		<-release
		return DefaultDial(eps)
	})
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if _, err := st.Reader(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Reader while the dial hangs: %v", err)
	}
	close(release)
	if _, err := st.Reader(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if len(dials) != 1 {
		t.Fatalf("%d dials, want the first one shared", len(dials))
	}
}

func TestStoreReadsAndWatches(t *testing.T) {
	ctx := testCtx(t)
	topo := topologyOn(shared.Take(t), "sts-tw-1", "md-tw-1")
	st := newStore(t, topo, as(t, topo, "md-tw-1"))
	key := AgentKey(PlaneMD, "md-tw-1")
	cli, err := st.client(ctx)
	if err != nil {
		t.Fatal(err)
	}
	r, err := st.Reader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	wch := r.Watch(wctx, key)
	if _, err := cli.Put(ctx, key, "v1"); err != nil {
		t.Fatal(err)
	}
	if resp, err := r.Get(ctx, key); err != nil || len(resp.Kvs) != 1 || string(resp.Kvs[0].Value) != "v1" {
		t.Fatalf("read back %v, %v", resp, err)
	}
	select {
	case w := <-wch:
		if err := w.Err(); err != nil || len(w.Events) != 1 || string(w.Events[0].Kv.Value) != "v1" {
			t.Fatalf("watch: %v %v", err, w.Events)
		}
	case <-ctx.Done():
		t.Fatal("no watch event")
	}
}
