package agent

import (
	"context"
	"testing"
	"time"

	"github.com/BullionBear/mftiko/internal/platform/kv/kvtest"
	"github.com/BullionBear/mftiko/internal/platform/sealbox"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

func TestPublishPubkey(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	srv := kvtest.Start(t)
	const inst = "td-tw-1"
	topo := state.Topology{
		Instances: map[string]string{state.ControllerInstance: "tw", inst: "tw"},
	}
	roles, err := state.StoreRoles(topo, map[string]state.Plane{inst: state.PlaneTD})
	if err != nil {
		t.Fatal(err)
	}
	srv.Apply(t, roles)
	cl, err := state.NewStore(topo, srv.DSNAs(inst), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	term, err := state.Campaign(ctx, cl, state.PlaneTD, inst, state.TermOptions{ID: "pubkey-test"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { term.Close(context.Background()) })
	reader := cl.Reader()
	key, err := sealbox.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	pub := key.Public()
	keyName := state.PubkeyKey(inst)
	if err := publishPubkey(ctx, reader, term, inst, pub); err != nil {
		t.Fatal(err)
	}
	kv := pubkeyKV(t, ctx, srv, keyName)
	if string(kv.Value) != pub.String() {
		t.Fatalf("value %q", kv.Value)
	}
	rev := kv.ModRevision
	if err := publishPubkey(ctx, reader, term, inst, pub); err != nil {
		t.Fatal(err)
	}
	kv = pubkeyKV(t, ctx, srv, keyName)
	if kv.ModRevision != rev {
		t.Fatalf("unchanged key rewritten: rev %d -> %d", rev, kv.ModRevision)
	}
	if _, err := srv.Client(t).Put(ctx, keyName, pub.String()+"\n"); err != nil {
		t.Fatal(err)
	}
	kv = pubkeyKV(t, ctx, srv, keyName)
	nlRev := kv.ModRevision
	if err := publishPubkey(ctx, reader, term, inst, pub); err != nil {
		t.Fatal(err)
	}
	kv = pubkeyKV(t, ctx, srv, keyName)
	if kv.ModRevision != nlRev || string(kv.Value) != pub.String()+"\n" {
		t.Fatalf("newline rewritten: rev %d -> %d value %q", nlRev, kv.ModRevision, kv.Value)
	}
	other, err := sealbox.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	if err := publishPubkey(ctx, reader, term, inst, other.Public()); err != nil {
		t.Fatal(err)
	}
	kv = pubkeyKV(t, ctx, srv, keyName)
	if string(kv.Value) != other.Public().String() || kv.ModRevision == nlRev {
		t.Fatalf("replacement %q rev %d (was %d)", kv.Value, kv.ModRevision, nlRev)
	}
}

func pubkeyKV(t *testing.T, ctx context.Context, srv *kvtest.Server, key string) (kv struct {
	Value       []byte
	ModRevision int64
}) {
	t.Helper()
	resp, err := srv.Client(t).Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Kvs) != 1 {
		t.Fatalf("%s: %d values", key, len(resp.Kvs))
	}
	kv.Value = append([]byte(nil), resp.Kvs[0].Value...)
	kv.ModRevision = resp.Kvs[0].ModRevision
	return kv
}
