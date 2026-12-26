package cli

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	apiv1 "github.com/BullionBear/mftiko/contract/gen/api/v1"
	"github.com/BullionBear/mftiko/internal/cli/apitest"
)

func TestSplitImage(t *testing.T) {
	const d = "sha256:0123"
	for in, want := range map[string][2]string{
		"reg.example/desk/td:v1":     {"reg.example/desk/td", "v1"},
		"registry:5000/desk/td:v1":   {"registry:5000/desk/td", "v1"},
		"registry:5000/desk/td@" + d: {"registry:5000/desk/td", d},
		"registry:5000/desk/td":      {},
		"reg.example/desk/td":        {},
		"reg.example/desk/td:":       {},
		":v1":                        {},
		"@" + d:                      {},
		"":                           {},
	} {
		repo, ref, ok := splitImage(in)
		if ok != (want[0] != "") || ok && (repo != want[0] || ref != want[1]) {
			t.Errorf("%q: %q %q %v", in, repo, ref, ok)
		}
	}
}

func TestAccountWorkerFlags(t *testing.T) {
	params := filepath.Join(t.TempDir(), "p.json")
	if err := os.WriteFile(params, []byte("{\"port\": 7497}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	run := func(home string, args ...string) result {
		return runAt(context.Background(), home, nil, strings.NewReader(""), append([]string{"--context", "dev", "account"}, args...)...)
	}
	creds := []string{"-key-file", writeCred(t, "test-key-a"), "-secret-file", writeCred(t, "test-secret-a"), "-key-type", "hmac"}

	t.Run("create", func(t *testing.T) {
		srv, home := startAcct(t, apitest.Option{})
		got := run(home, append([]string{"create", "-name", "ib", "-kind", "IBKR", "-exchange", "ibkr", "-exch-account-uid", "U1",
			"-worker", "registry:5000/desk/ibkr:v3", "-worker-params", params}, creds...)...)
		if got.code != ExitOK {
			t.Fatalf("%+v", got)
		}
		b := createBody(t, srv.Calls())
		if b.Exchange == nil || *b.Exchange != "ibkr" || b.Worker == nil || b.Worker.Repository != "registry:5000/desk/ibkr" ||
			b.Worker.Ref != "v3" || string(*b.Worker.Params) != `{"port":7497}` || b.Credentials.Passphrase != nil {
			t.Fatalf("%+v", b)
		}
	})
	t.Run("create without them", func(t *testing.T) {
		srv, home := startAcct(t, apitest.Option{})
		if got := run(home, append([]string{"create", "-name", "ib", "-kind", "IBKR", "-exch-account-uid", "U1"}, creds...)...); got.code == ExitOK {
			t.Fatalf("a kind nobody knows was sent: %+v", got)
		}
		if n := len(opCalls(srv.Calls(), "CreateAccount")); n != 0 {
			t.Fatalf("%d requests", n)
		}
	})

	acct := seedAccount(7, "ada-okx", "Okx")
	acct.Worker = &apiv1.AccountWorker{Repository: "reg.example/td", Digest: "sha256:" + strings.Repeat("a", 64), Params: ptrRaw(`{"x":1}`)}
	for _, c := range []struct {
		name string
		args []string
		want string // the worker member of the request; "" is none
	}{
		{"keep", nil, ""},
		{"set", []string{"-worker", "reg.example/td@" + acct.Worker.Digest}, `{"ref":"` + acct.Worker.Digest + `","repository":"reg.example/td"}`},
		{"built-in", []string{"-worker", "none"}, "null"},
	} {
		t.Run(c.name, func(t *testing.T) {
			srv, home := startAcct(t, apitest.Option{Accounts: []apiv1.Account{acct}})
			got := run(home, append([]string{"update", "7"}, c.args...)...)
			if got.code != ExitOK || !strings.Contains(got.out, "reg.example/td@sha256:aaa") || !strings.Contains(got.out, `{"x":1}`) {
				t.Fatalf("%+v", got)
			}
			var m map[string]json.RawMessage
			if err := json.Unmarshal(opCalls(srv.Calls(), "UpdateAccount")[0].Body, &m); err != nil {
				t.Fatal(err)
			}
			if string(m["worker"]) != c.want || string(m["revision"]) != "1" {
				t.Fatalf("sent %s, want worker %s", m, c.want)
			}
		})
	}
	t.Run("usage", func(t *testing.T) {
		srv, home := startAcct(t, apitest.Option{Accounts: []apiv1.Account{acct}})
		list := filepath.Join(t.TempDir(), "l.json")
		if err := os.WriteFile(list, []byte("[1]"), 0o600); err != nil {
			t.Fatal(err)
		}
		for want, args := range map[string][]string{
			"-worker-params needs -worker":                    {"update", "7", "-worker-params", params},
			"-worker none takes no -worker-params":            {"update", "7", "-worker", "none", "-worker-params", params},
			"-worker is REPOSITORY:TAG or REPOSITORY@DIGEST":  {"update", "7", "-worker", "reg.example/td"},
			"-worker-params is not a file with a JSON object": {"update", "7", "-worker", "reg.example/td:v1", "-worker-params", list},
			"no such file":                {"update", "7", "-worker", "reg.example/td:v1", "-worker-params", params + ".missing"},
			"-exchange cannot be changed": {"update", "7", "-exchange", "ibkr"},
			"flag not accepted: -worker":  {"show", "7", "-worker", "none"},
		} {
			if got := run(home, args...); got.code == ExitOK || !strings.Contains(got.err, want) {
				t.Errorf("%v: %+v, want %q", args, got, want)
			}
		}
		if n := len(opCalls(srv.Calls(), "UpdateAccount")); n != 0 {
			t.Errorf("%d updates were sent", n)
		}
	})
}

func ptrRaw(s string) *json.RawMessage { r := json.RawMessage(s); return &r }
