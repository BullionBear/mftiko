package state

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/BullionBear/mftiko/internal/platform/kv"
	"github.com/BullionBear/mftiko/internal/platform/kv/kvtest"
)

// testTimeout bounds every integration test; generous so a slow -race run does not flake.
const testTimeout = 60 * time.Second

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	t.Cleanup(cancel)
	return ctx
}

func mustGet(t *testing.T, ctx context.Context, c *kv.Client, key string) *kv.GetResponse {
	t.Helper()
	resp, err := c.Get(ctx, key)
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	return resp
}

// valueOf is the key's value, or ok=false if it is absent.
func valueOf(t *testing.T, ctx context.Context, c *kv.Client, key string) (val string, ok bool) {
	t.Helper()
	kvs := mustGet(t, ctx, c, key).Kvs
	if len(kvs) == 0 {
		return "", false
	}
	return string(kvs[0].Value), true
}

// planeOf goes by the names the tests use.
func planeOf(inst string) Plane {
	if inst == ControllerInstance {
		return PlaneCtl
	}
	p, _, _ := strings.Cut(inst, "-")
	return Plane(p)
}

// topologyOn is a topology of instances, all in region tw, whose roles s has.
func topologyOn(t *testing.T, s *kvtest.Server, instances ...string) Topology {
	t.Helper()
	topo := Topology{Instances: map[string]string{}}
	planes := map[string]Plane{}
	for _, inst := range instances {
		topo.Instances[inst] = "tw"
		if inst != ControllerInstance {
			planes[inst] = planeOf(inst)
		}
	}
	all := topo.clone()
	all.Instances[ControllerInstance] = "tw"
	roles, err := StoreRoles(all, planes)
	if err != nil {
		t.Fatal(err)
	}
	s.Apply(t, roles)
	return topo
}

// onShared is a store of the test's own on the shared server, with the roles of instances.
func onShared(t *testing.T, instances ...string) (*kvtest.Server, Topology) {
	t.Helper()
	s := shared.Take(t)
	return s, topologyOn(t, s, instances...)
}

// newStore is one process of inst; "" is the owner's.
func newStore(t *testing.T, s *kvtest.Server, topo Topology, inst string) *Store {
	t.Helper()
	dsn := s.DSN()
	if inst != "" {
		dsn = s.DSNAs(inst)
	}
	return openStore(t, topo, dsn)
}

func openStore(t *testing.T, topo Topology, dsn string) *Store {
	t.Helper()
	st, err := NewStore(topo, dsn, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	return st
}

// Nothing is dialled until the store is used.
func TestStoreLazy(t *testing.T) {
	st := openStore(t, someInstances(), "postgres://x@127.0.0.1:1/x")
	r := st.Reader()
	if _, err := r.Get(testCtx(t), "/x"); !kv.Unavailable(err) {
		t.Fatalf("nothing listens: %v", err)
	}
	cp := st.Topology()
	cp.Instances["md-jp-1"] = "tw"
	if r, _ := st.Topology().RegionOf("md-jp-1"); r != "jp" {
		t.Fatal("Topology() exposed the store's own copy")
	}
	st.Close()
	st.Close()
	if _, err := r.Get(testCtx(t), "/x"); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("Get after Close: %v", err)
	}
	select {
	case <-r.Done():
	default:
		t.Fatal("Done is open after Close")
	}
}

func TestNewStoreRejects(t *testing.T) {
	if _, err := NewStore(Topology{Instances: map[string]string{"X": "tw"}}, "postgres://x@127.0.0.1:1/x", nil); !errors.Is(err, ErrBadTopology) {
		t.Errorf("bad topology: %v", err)
	}
	if _, err := NewStore(someInstances(), "nope://", nil); !errors.Is(err, kv.ErrBadDSN) {
		t.Errorf("bad DSN: %v", err)
	}
}
