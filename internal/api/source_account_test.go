package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	apiv1 "github.com/BullionBear/mftiko/contract/gen/api/v1"
	sessionv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1"
	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/internal/platform/sealbox"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

func sourceSpec(id int64) *sessionv1.SessionSpec {
	return &sessionv1.SessionSpec{
		Sources: []*sessionv1.SourceDecl{{Name: "sbe", ApiId: id}, {Name: "open"}},
		Feeds: []*sessionv1.FeedDecl{
			{Feed: "trade.A", MdInstance: "md-tw-1", Source: "sbe"}, {Feed: "trade.B", MdInstance: "md-tw-1", Source: "sbe"},
			{Feed: "trade.C", MdInstance: "md-jp-1", Source: "sbe"}, {Feed: "trade.D", MdInstance: "md-tw-1", Source: "open"},
			{Feed: "trade.E", MdInstance: "md-tw-1"},
		},
	}
}

func TestSpecReplicas(t *testing.T) {
	spec := sourceSpec(7)
	spec.Accounts = []*sessionv1.AccountDecl{{Name: "a", ApiId: 9, TdInstance: "td-tw-1"}, {Name: "b", ApiId: 7, TdInstance: "td-tw-1"}}
	want := []replicaKey{{"td-tw-1", 9}, {"td-tw-1", 7}, {"md-tw-1", 7}, {"md-jp-1", 7}}
	if got := specReplicas(spec); !slices.Equal(got, want) {
		t.Errorf("replicas %v, want %v", got, want)
	}
	if got := specAPIIDs(spec); !slices.Equal(got, []int64{7, 9}) {
		t.Errorf("api_ids %v", got)
	}
	if got := specAPIIDs(&sessionv1.SessionSpec{}); got == nil || len(got) != 0 {
		t.Errorf("no accounts: %v", got)
	}
}

func (f *accountFix) publishMD(t *testing.T, inst string) *sealbox.PrivateKey {
	t.Helper()
	k, err := sealbox.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	key := state.PubkeyKey(state.PlaneMD, inst)
	if _, err := f.env.servers[f.env.region(t, key)].Client(t).Put(t.Context(), key, k.Public().String()); err != nil {
		t.Fatal(err)
	}
	until(t, 10*time.Second, "pubkey of "+inst, func() error {
		if got, ok := f.srv.adopted(inst); !ok || got != k.Public() {
			return errors.New("not cached")
		}
		return nil
	})
	return k
}

func (f *accountFix) opens(t *testing.T, inst string, id int64, k *sealbox.PrivateKey, secret string) error {
	t.Helper()
	key := state.AccountKey(f.env.cfg.Planes[inst], inst, id)
	kv := f.env.get(t, f.env.region(t, key), key)
	if kv == nil {
		return errors.New("no projection")
	}
	if strings.Contains(string(kv.Value), secret) {
		t.Fatal("the plaintext is in etcd")
	}
	rec := &statev1.Account{}
	if err := proto.Unmarshal(kv.Value, rec); err != nil {
		return err
	}
	got, err := sealbox.OpenCredentials(k, rec.GetSealedCredentials(), id, rec.GetKind())
	if err != nil {
		return err
	}
	if got.Secret != secret {
		return errors.New("another secret")
	}
	return nil
}

// The credentials of a source follow the life of a TD account's replica (E24-D006, E21-D005): sealed to every MD
// instance that runs the source, resealed when that instance's key or the account changes, kept while a session names
// them, and removed with the account.
func TestSourceAccount(t *testing.T) {
	f := newAccountFix(t, startAccountsDB(t))
	code, _, body := f.call(t, http.MethodPost, "/api/v1/accounts", accountBody("sbe", "Binance", "", "ed25519", "k", "SECRET-ONE", "", nil))
	if code != http.StatusCreated {
		t.Fatalf("create %d %s", code, body)
	}
	var acc apiv1.Account
	if err := json.Unmarshal(body, &acc); err != nil {
		t.Fatal(err)
	}
	spec := sourceSpec(acc.ApiId)
	ptrTo := func(s string) *string { return &s }
	req := apiv1.SessionCreate{Feeds: &[]apiv1.FeedDeclInput{
		{Feed: "trade.A", MdInstance: "md-tw-1", Source: ptrTo("sbe")}, {Feed: "trade.C", MdInstance: "md-jp-1", Source: ptrTo("sbe")}}}
	check := func(id int64) string {
		var fields fieldList
		if err := f.srv.sourceAccount(t.Context(), req, &sessionv1.SourceDecl{Name: "sbe", ApiId: id}, "/sources/0/api_id", &fields); err != nil {
			t.Fatal(err)
		}
		return reasons(fields)
	}

	// An instance with no public key cannot be sent anything: the request is refused, and nothing is written.
	tw := f.publishMD(t, "md-tw-1")
	if got, want := check(acc.ApiId), "/sources/0/api_id md instance md-jp-1 does not take credentials: it has no public key"; got != want {
		t.Fatalf("%q, want %q", got, want)
	}
	var none *pubkeyUnavailable
	if err := f.srv.ensureSessionReplicas(t.Context(), spec); !errors.As(err, &none) || none.inst != "md-jp-1" {
		t.Fatalf("%v", err)
	}
	f.wantReplica(t, "md-tw-1", acc.ApiId, false)
	if got := check(acc.ApiId + 1); got != "/sources/0/api_id was not found" {
		t.Fatalf("%q", got)
	}

	jp := f.publishMD(t, "md-jp-1")
	if got := check(acc.ApiId); got != "" {
		t.Fatalf("%q", got)
	}
	if err := f.srv.ensureSessionReplicas(t.Context(), spec); err != nil {
		t.Fatal(err)
	}
	for inst, k := range map[string]*sealbox.PrivateKey{"md-tw-1": tw, "md-jp-1": jp} {
		if err := f.opens(t, inst, acc.ApiId, k, "SECRET-ONE"); err != nil {
			t.Fatalf("%s: %v", inst, err)
		}
	}
	if f.hasEtcdAccount(t, "td-tw-1", acc.ApiId) {
		t.Fatal("a TD instance was given the account")
	}

	// A new key of one instance.
	tw = f.publishMD(t, "md-tw-1")
	until(t, 10*time.Second, "resealed", func() error { return f.opens(t, "md-tw-1", acc.ApiId, tw, "SECRET-ONE") })
	if !strings.Contains(f.log.String(), "md pubkey changed") {
		t.Errorf("log %s", f.log.String())
	}
	m := f.metrics(t)
	if !strings.Contains(m, `mftiko_md_pubkey_changed_total{md_instance="md-tw-1"} 1`+"\n") || strings.Contains(m, "mftiko_td_pubkey_changed_total{") {
		t.Errorf("metrics %s", m)
	}

	// New credentials of the account.
	key := f.putSpec(t, "s-1", spec)
	code, _, body = f.call(t, http.MethodPut, fmt.Sprintf("/api/v1/accounts/%d", acc.ApiId),
		fmt.Sprintf(`{"revision":%d,"credentials":{"key_type":"ed25519","key":"k","secret":"SECRET-TWO"}}`, acc.Revision))
	if code != http.StatusOK {
		t.Fatalf("update %d %s", code, body)
	}
	for inst, k := range map[string]*sealbox.PrivateKey{"md-tw-1": tw, "md-jp-1": jp} {
		if err := f.opens(t, inst, acc.ApiId, k, "SECRET-TWO"); err != nil {
			t.Fatalf("%s: %v", inst, err)
		}
	}

	// A session that names it only in a source holds it.
	now := f.waitAccount(t, acc.ApiId)
	if !slices.Equal(now.ReferencedBy, []string{"s-1"}) {
		t.Errorf("referenced_by %v", now.ReferencedBy)
	}
	del := fmt.Sprintf("/api/v1/accounts/%d?revision=%d", acc.ApiId, now.Revision)
	code, _, body = f.call(t, http.MethodDelete, del, "")
	if code != http.StatusConflict || !strings.Contains(string(body), "referenced") {
		t.Fatalf("delete %d %s", code, body)
	}
	uses, err := f.srv.replicaUses(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if !uses[replicaKey{"md-tw-1", acc.ApiId}].live || !uses[replicaKey{"md-jp-1", acc.ApiId}].live {
		t.Errorf("uses %v", uses)
	}
	f.dropSpec(t, key)
	code, _, body = f.call(t, http.MethodDelete, del, "")
	if code != http.StatusNoContent {
		t.Fatalf("delete %d %s", code, body)
	}
	if f.hasEtcdAccount(t, "md-tw-1", acc.ApiId) || f.hasEtcdAccount(t, "md-jp-1", acc.ApiId) {
		t.Error("the projection outlived the account")
	}
	if l := f.log.String(); strings.Contains(l, "SECRET-") {
		t.Error("the log has the plaintext")
	}
}
