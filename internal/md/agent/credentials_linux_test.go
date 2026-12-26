package agent

import (
	"context"
	"encoding/base64"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	mdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/mdctl/v1"
	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/internal/platform/sealbox"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

func (e *env) etcd(f func(ctx context.Context)) {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f(ctx)
}

// putAccount is what the API does: seal to the key the instance published, and project.
func (e *env) putAccount(id int64, secret string) {
	e.t.Helper()
	e.etcd(func(ctx context.Context) {
		resp, err := e.root.Get(ctx, state.PubkeyKey(state.PlaneMD, testInst))
		if err != nil || len(resp.Kvs) != 1 {
			e.t.Fatalf("public key: %v %v", err, resp)
		}
		pub, err := sealbox.ParsePublicKey(string(resp.Kvs[0].Value))
		if err != nil {
			e.t.Fatal(err)
		}
		sealed, err := sealbox.SealCredentials(pub, id, "Binance", sealbox.Credentials{KeyType: "ed25519", Key: "the-key", Secret: secret})
		if err != nil {
			e.t.Fatal(err)
		}
		b, err := proto.Marshal(&statev1.Account{Name: "md", Kind: "Binance", SealedCredentials: sealed, Enabled: true})
		if err != nil {
			e.t.Fatal(err)
		}
		if _, err := e.root.Put(ctx, state.AccountKey(state.PlaneMD, testInst, id), string(b)); err != nil {
			e.t.Fatal(err)
		}
	})
}

func inits(t *testing.T, path string) []*mdctlv1.InitPayload {
	t.Helper()
	var out []*mdctlv1.InitPayload
	for _, l := range readJournal(t, path) {
		if l.Event != "init" {
			continue
		}
		raw, err := base64.StdEncoding.DecodeString(l.Payload)
		if err != nil {
			t.Fatal(err)
		}
		p := &mdctlv1.InitPayload{}
		if err := proto.Unmarshal(raw, p); err != nil {
			t.Fatal(err)
		}
		out = append(out, p)
	}
	return out
}

// A source that names an account waits for its credentials, gets them in Init, is replaced when they change and stops
// when they are gone. One that names none gets none. The plaintext is in no file of the agent and in no etcd key.
func TestSourceCredentials(t *testing.T) {
	const first, second = "SECRET-ONE-0123456789", "SECRET-TWO-0123456789"
	e := setup(t)
	a, b := testSource("a"), testSource("b")
	a.ApiId = 7
	fs, paths := sourceEnvs(e, nil, a, b)
	key, err := sealbox.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	e.cfg.Sources, e.cfg.Pubkey = fs, key.Public()
	e.cfg.Unseal = func(sealed []byte, id int64, kind string) (sealbox.Credentials, error) {
		return sealbox.OpenCredentials(key, sealed, id, kind)
	}
	stop, _, _ := e.start()
	defer stop()
	btc := feedKey("mark_price")
	ready, pending := statev1.EntryState_ENTRY_STATE_READY, statev1.EntryState_ENTRY_STATE_PENDING
	e.putSource("s1", btc, a)
	e.putSource("s2", btc, b)
	reason := func(want string) {
		t.Helper()
		e.wait(func() bool { return e.ack("s1", btc, pending).GetReason() == want })
	}
	reason(ReasonNoAccount)
	e.ack("s2", btc, ready)
	if _, err := os.Stat(paths[a.Id]); err == nil {
		t.Fatal("the worker was started without its credentials")
	}

	e.putAccount(7, first)
	e.ack("s1", btc, ready)
	e.putAccount(7, second)
	e.wait(func() bool { return len(inits(t, paths[a.Id])) == 2 })
	e.ack("s1", btc, ready)
	got := inits(t, paths[a.Id])
	for i, secret := range []string{first, second} {
		want := &mdctlv1.Credentials{KeyType: "ed25519", Key: "the-key", Secret: secret}
		if !proto.Equal(got[i].GetCredentials(), want) {
			t.Errorf("init %d: wrong credentials", i)
		}
	}
	if c := inits(t, paths[b.Id])[0].GetCredentials(); c != nil {
		t.Error("a source without api_id was given credentials")
	}

	// Sealed for another account: not usable, and it says why.
	e.etcd(func(ctx context.Context) {
		resp, err := e.root.Get(ctx, state.AccountKey(state.PlaneMD, testInst, 7))
		if err != nil {
			t.Fatal(err)
		}
		acc := &statev1.Account{}
		if err := proto.Unmarshal(resp.Kvs[0].Value, acc); err != nil {
			t.Fatal(err)
		}
		acc.Kind = "Okx"
		val, err := proto.Marshal(acc)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := e.root.Put(ctx, state.AccountKey(state.PlaneMD, testInst, 7), string(val)); err != nil {
			t.Fatal(err)
		}
	})
	reason("credentials_other_account")
	e.etcd(func(ctx context.Context) {
		if _, err := e.root.Delete(ctx, state.AccountKey(state.PlaneMD, testInst, 7)); err != nil {
			t.Fatal(err)
		}
	})
	reason(ReasonNoAccount)
	e.wait(func() bool { return countEvent(t, paths[a.Id], "stop") == 2 })
	if n := countEvent(t, paths[b.Id], "stop"); n != 0 {
		t.Error("the other source was stopped too")
	}

	leaked := func(where string, data []byte) {
		if strings.Contains(string(data), "SECRET-") || strings.Contains(string(data), base64.StdEncoding.EncodeToString([]byte(first))) {
			t.Errorf("%s has the plaintext", where)
		}
	}
	e.etcd(func(ctx context.Context) {
		resp, err := e.root.Get(ctx, state.Root, clientv3.WithPrefix())
		if err != nil {
			t.Fatal(err)
		}
		for _, kv := range resp.Kvs {
			leaked(string(kv.Key), kv.Value)
		}
	})
	leaked("the agent's log", []byte(e.log.String()))
	files := 0
	if err := filepath.WalkDir(e.cfg.WorkDir, walkFiles(func(path string, data []byte) { files++; leaked(path, data) })); err != nil {
		t.Fatal(err)
	}
	if files == 0 {
		t.Error("no file was looked at")
	}
}

func walkFiles(f func(path string, data []byte)) fs.WalkDirFunc {
	return func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() {
			return nil // a worker's directory may go while it is walked
		}
		if b, err := os.ReadFile(path); err == nil {
			f(path, b)
		}
		return nil
	}
}

// An instance without a seal key publishes no public key, and says why a source waits.
func TestSourceCredentialsOff(t *testing.T) {
	e := setup(t)
	a := testSource("a")
	a.ApiId = 7
	e.cfg.Sources, _ = sourceEnvs(e, nil, a)
	stop, _, _ := e.start()
	defer stop()
	e.putSource("s1", feedKey("mark_price"), a)
	e.wait(func() bool {
		return e.ack("s1", feedKey("mark_price"), statev1.EntryState_ENTRY_STATE_PENDING).GetReason() == ReasonCredentialsOff
	})
	e.etcd(func(ctx context.Context) {
		resp, err := e.root.Get(ctx, state.PubkeyKey(state.PlaneMD, testInst))
		if err != nil || len(resp.Kvs) != 0 {
			t.Fatalf("public key %v %v", resp, err)
		}
	})
}
