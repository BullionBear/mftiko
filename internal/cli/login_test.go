package cli

import (
	"context"
	"strings"
	"testing"

	"github.com/BullionBear/mftiko/internal/cli/apitest"
)

func TestPasswordLogin(t *testing.T) {
	const password = "correct horse battery"
	srv := apitest.Start(apitest.Option{Token: tokenA, Name: "ada", Password: password})
	defer srv.Close()
	home := t.TempDir()
	path := writeConfig(t, home, configYAML(srv.URL(), true, tokenB))
	stored := func() string {
		t.Helper()
		f, err := Load(path)
		if err != nil {
			t.Fatal(err)
		}
		return f.Contexts["dev"].Token
	}

	got := runAt(context.Background(), home, nil, strings.NewReader("not the password\n"), "login", "-context", "dev", "-username", "ada")
	if got.code != ExitUnauthenticated || !strings.Contains(got.err, "wrong username or password") || stored() != tokenB {
		t.Fatalf("wrong password: exit %d stderr %q", got.code, got.err)
	}
	got = runAt(context.Background(), home, nil, strings.NewReader("\n"), "login", "-context", "dev", "-username", "ada")
	if got.code != ExitUsage || len(srv.Calls()) != 1 {
		t.Fatalf("no password: exit %d stderr %q", got.code, got.err)
	}

	got = runAt(context.Background(), home, nil, strings.NewReader(password+"\n"), "login", "-context", "dev", "-username", "ada")
	if got.code != ExitOK || !strings.Contains(got.out, "ada") || stored() != tokenA {
		t.Fatalf("login: exit %d stdout %q stderr %q", got.code, got.out, got.err)
	}
	noLeak(t, password, got.out+got.err)
	noLeak(t, tokenA, got.out+got.err)
	calls := srv.Calls()
	login, me := calls[len(calls)-2], calls[len(calls)-1]
	if login.Operation != "Login" || login.Authorization != "" || login.ContentType != "application/json" ||
		me.Operation != "GetMe" || me.Authorization != "Bearer "+tokenA || me.Cookie != "" {
		t.Fatalf("calls %+v %+v", login, me)
	}

	got = runAt(context.Background(), home, nil, strings.NewReader(""), "logout", "-context", "dev")
	if got.code != ExitOK || stored() != "" {
		t.Fatalf("logout: exit %d stderr %q", got.code, got.err)
	}
	if calls = srv.Calls(); calls[len(calls)-1].Operation != "Logout" || calls[len(calls)-1].Authorization != "Bearer "+tokenA {
		t.Fatalf("calls %+v", calls)
	}
	got = runAt(context.Background(), home, nil, strings.NewReader(""), "logout", "-context", "dev")
	if got.code != ExitUsage || !strings.Contains(got.err, "not logged in") {
		t.Fatalf("logout again: exit %d stderr %q", got.code, got.err)
	}
	got = runAt(context.Background(), home, nil, strings.NewReader(""), "whoami", "-context", "dev", "-username", "ada")
	if got.code != ExitUsage || !strings.Contains(got.err, "flag not accepted: -username") {
		t.Fatalf("whoami -username: exit %d stderr %q", got.code, got.err)
	}
}
