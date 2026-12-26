package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	apiv1 "github.com/BullionBear/mftiko/contract/gen/api/v1"
	sessionv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1"
	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/internal/platform/artifact"
	"github.com/BullionBear/mftiko/internal/platform/artifact/artifacttest"
	"github.com/BullionBear/mftiko/internal/platform/sealbox"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// workerFix is an account server with a registry that has two TD workers and something that is not one.
type workerFix struct {
	*accountFix
	repo, v1, v2 string
}

func newWorkerFix(t *testing.T) *workerFix {
	t.Helper()
	reg := artifacttest.New(t)
	f := &workerFix{accountFix: newAccountFix(t, startAccountsDB(t)), repo: reg.Addr() + "/desk/td"}
	f.v1 = reg.Push(t, "desk/td", "v1", artifact.KindTDAccount, tinyELF(), nil)
	f.v2 = reg.Push(t, "desk/td", "v2", artifact.KindTDAccount, append(tinyELF(), 0), nil)
	reg.Push(t, "desk/md", "v1", artifact.KindMDConn, tinyELF(), nil)
	cat, err := artifact.OpenCatalog(artifact.Registry{PlainHTTPHosts: []string{reg.Addr()}})
	if err != nil {
		t.Fatal(err)
	}
	f.srv.cfg.Allow, f.srv.catalog = []string{reg.Addr() + "/desk"}, cat
	return f
}

func (f *workerFix) worker(ref string, params any) map[string]any {
	w := map[string]any{"repository": f.repo, "ref": ref}
	if params != nil {
		w["params"] = params
	}
	return w
}

func (f *workerFix) send(t *testing.T, method, path, body string, want int) apiv1.Account {
	t.Helper()
	code, _, raw := f.call(t, method, path, body)
	if code != want {
		t.Fatalf("%s %s: %d %s", method, path, code, raw)
	}
	var a apiv1.Account
	if code < 300 {
		if err := json.Unmarshal(raw, &a); err != nil {
			t.Fatal(err)
		}
	}
	return a
}

func (f *workerFix) patch(t *testing.T, a apiv1.Account, fields string) apiv1.Account {
	t.Helper()
	return f.send(t, http.MethodPut, fmt.Sprintf("/api/v1/accounts/%d", a.ApiId), fmt.Sprintf(`{"revision":%d%s}`, a.Revision, fields), http.StatusOK)
}

// A declared worker is on the account and in every etcd value written for it, whichever way the value came about: one
// that lost it would put the account back on the built-in worker without a word.
func TestAccountWorker(t *testing.T) {
	f := newWorkerFix(t)
	const inst = "td-jp-1"
	body := withField(accountBody("desk", "Binance", "", "hmac", "k", "s", "", nil), "worker", f.worker("v1", map[string]any{"b": 1, "a": []int{2}}))
	a := f.send(t, http.MethodPost, "/api/v1/accounts", body, http.StatusCreated)
	params := `{"a":[2],"b":1}` // as the test's encoder wrote it
	if a.Worker == nil || a.Worker.Digest != f.v1 || a.Worker.Repository != f.repo || string(*a.Worker.Params) != params {
		t.Fatalf("worker %+v", a.Worker)
	}
	if got := f.waitAccount(t, a.ApiId); got.Worker == nil || got.Worker.Digest != f.v1 {
		t.Fatalf("read back %+v", got.Worker)
	}
	check := func(how, code, params string) {
		t.Helper()
		w := f.stored(t, inst, a.ApiId).GetWorker()
		if w.GetCode() != code || w.GetRepository() != f.repo || string(w.GetParams()) != params {
			t.Fatalf("%s: etcd has %v", how, w)
		}
	}
	key := state.AccountKey(state.PlaneTD, inst, a.ApiId)
	f.project(t, a.ApiId, inst)
	check("session create", f.v1, params)

	if _, err := f.env.servers["jp"].Client(t).Delete(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	f.srv.reconcileOnce(t.Context())
	check("reconcile", f.v1, params)

	k, err := sealbox.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	before := f.stored(t, inst, a.ApiId).GetSealedCredentials()
	if _, err := f.env.servers["jp"].Client(t).Put(t.Context(), state.PubkeyKey(state.PlaneTD, inst), k.Public().String()); err != nil {
		t.Fatal(err)
	}
	until(t, 15*time.Second, "the credentials sealed to the new key", func() error {
		if string(f.stored(t, inst, a.ApiId).GetSealedCredentials()) == string(before) {
			return errors.New("still the old ones")
		}
		return nil
	})
	check("reseal", f.v1, params)

	// An update that does not name the worker keeps it.
	a = f.patch(t, a, `,"settings":{"cancel_on_disconnect_s":5}`)
	check("another field", f.v1, params)
	a = f.patch(t, a, `,"credentials":{"key_type":"hmac","key":"k2","secret":"s2"}`)
	check("credentials", f.v1, params)

	rev := a.Revision
	if a = f.patch(t, a, `,"worker":`+asJSON(t, f.worker("v1", json.RawMessage(params)))); a.Revision != rev {
		t.Fatalf("the same worker took revision %d to %d", rev, a.Revision)
	}
	if a = f.patch(t, a, `,"worker":`+asJSON(t, f.worker("v2", nil))); a.Worker.Digest != f.v2 || a.Worker.Params != nil || a.Revision != rev+1 {
		t.Fatalf("after the change: %+v revision %d", a.Worker, a.Revision)
	}
	check("update", f.v2, "")

	// Null is the built-in worker again, and then the value is what it was before there were declared ones.
	if a = f.patch(t, a, `,"worker":null`); a.Worker != nil {
		t.Fatalf("still %+v", a.Worker)
	}
	rec := f.stored(t, inst, a.ApiId)
	want, err := proto.Marshal(&statev1.Account{
		Name: "desk", Kind: "Binance", SealedCredentials: rec.GetSealedCredentials(),
		Settings: &statev1.AccountSettings{CancelOnDisconnectS: 5}, Enabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := f.env.get(t, "jp", key); string(got.Value) != string(want) {
		t.Fatalf("an account without a worker is %x, want %x", got.Value, want)
	}
}

func asJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// An exchange the platform does not know: the account says which one it is, and only a declared worker can trade it.
func TestAccountUnknownKind(t *testing.T) {
	f := newWorkerFix(t)
	body := withField(accountBody("ib", "IBKR", "", "hmac", "test-key-a", "test-secret-a", "", nil), "exchange", "ibkr")
	a := f.send(t, http.MethodPost, "/api/v1/accounts", body, http.StatusCreated)
	if a.Kind != "IBKR" || a.Exchange == nil || *a.Exchange != "ibkr" || a.Worker != nil {
		t.Fatalf("created %+v", a)
	}
	session := func() string {
		var fields fieldList
		req := apiv1.SessionCreate{Accounts: &[]apiv1.AccountDeclInput{{Name: "a", ApiId: a.ApiId, TdInstance: "td-jp-1", AlgoIds: []int{1}}}}
		if err := f.srv.fillAccounts(t.Context(), req, &sessionv1.SessionSpec{}, &fields); err != nil {
			t.Fatal(err)
		}
		return reasons(fields)
	}
	if got, want := session(), "/accounts/0/api_id the account has no worker: its kind is not built in"; got != want {
		t.Fatalf("%q, want %q", got, want)
	}
	// The credentials follow no rule but that they are there: a passphrase is fine too.
	a = f.patch(t, a, `,"credentials":{"key_type":"ed25519","key":"u","secret":"p","passphrase":"x"},"worker":`+asJSON(t, f.worker("v1", nil)))
	if got := session(); got != "" {
		t.Fatalf("with a worker: %q", got)
	}
	f.project(t, a.ApiId, "td-jp-1")
	rec := f.stored(t, "td-jp-1", a.ApiId)
	got, err := sealbox.OpenCredentials(f.keys["td-jp-1"], rec.GetSealedCredentials(), a.ApiId, "IBKR")
	if err != nil || got.Key != "u" || got.Passphrase != "x" || rec.GetWorker().GetCode() != f.v1 {
		t.Fatalf("%v %+v", err, rec)
	}
	if got := f.waitAccount(t, a.ApiId); *got.Exchange != "ibkr" {
		t.Fatalf("exchange %q", *got.Exchange)
	}
}

func TestAccountWorkerRefused(t *testing.T) {
	f := newWorkerFix(t)
	base := accountBody("x", "Binance", "", "hmac", "k", "s", "", nil)
	unknown := accountBody("x", "IBKR", "", "hmac", "k", "s", "", nil)
	with := func(k string, v any) map[string]any { m := f.worker("v1", nil); m[k] = v; return m }
	for name, c := range map[string]struct{ body, path, reason string }{
		"not allowed":        {withField(base, "worker", with("repository", "elsewhere.example/td")), "/worker/repository", "is not allowed"},
		"no ref":             {withField(base, "worker", with("ref", "")), "/worker/ref", "required"},
		"unknown ref":        {withField(base, "worker", with("ref", "v9")), "/worker/ref", "was not found"},
		"an MD worker":       {withField(base, "worker", with("repository", f.repo[:len(f.repo)-2]+"md")), "/worker/ref", "is not a td.account artifact"},
		"params":             {withField(base, "worker", with("params", []int{1})), "/worker/params", "must be a JSON object"},
		"exchange, known":    {withField(base, "exchange", "binance"), "/exchange", "is only for a kind the platform does not know"},
		"no exchange":        {withField(unknown, "worker", f.worker("v1", nil)), "/kind", "is not accepted: a kind the platform does not know needs exchange"},
		"a bad exchange":     {withField(unknown, "exchange", "IBKR"), "/exchange", "is not a lower case name"},
		"a bad kind":         {withField(withField(base, "kind", "ib_kr"), "exchange", "ibkr"), "/kind", "is not accepted: a kind the platform does not know needs exchange"},
		"no secret, unknown": {withField(accountBody("x", "IBKR", "", "hmac", "k", "", "", nil), "exchange", "ibkr"), "/credentials/secret", "required"},
	} {
		code, _, raw := f.call(t, http.MethodPost, "/api/v1/accounts", c.body)
		if code != http.StatusBadRequest {
			t.Errorf("%s: %d %s", name, code, raw)
			continue
		}
		if got := fieldReason(t, raw, c.path); got != c.reason {
			t.Errorf("%s: %q, want %q", name, got, c.reason)
		}
	}
	// A kind the built-in worker does not run is fine with a declared one (E06-D014).
	pm := accountBody("pm", "BinancePM", "", "hmac", "k", "s", "", nil)
	f.send(t, http.MethodPost, "/api/v1/accounts", pm, http.StatusBadRequest)
	f.send(t, http.MethodPost, "/api/v1/accounts", withField(pm, "worker", f.worker("v1", nil)), http.StatusCreated)

	f.srv.catalog = nil
	code, _, raw := f.call(t, http.MethodPost, "/api/v1/accounts", withField(base, "worker", f.worker("v1", nil)))
	if code != http.StatusServiceUnavailable {
		t.Errorf("no registry: %d %s", code, raw)
	}
	f.send(t, http.MethodPost, "/api/v1/accounts", base, http.StatusCreated) // which an account without a worker does not need
}
