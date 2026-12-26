package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/BullionBear/mftiko/internal/platform/state"
)

const deployment = `{
  "regions":   {"tw": {"endpoints": ["http://etcd-tw:2379"]}, "jp": {"endpoints": ["http://etcd-jp:2379"]}},
  "instances": {"controller": "tw", "md-tw-1": "tw", "sts-tw-1": "tw", "td-jp-1": "jp"},
  "planes":    {"md-tw-1": "md", "sts-tw-1": "sts", "td-jp-1": "td"}
}`

func TestJSON(t *testing.T) {
	var out bytes.Buffer
	if err := run("-", "json", strings.NewReader(deployment), &out); err != nil {
		t.Fatal(err)
	}
	var tables map[string]state.AuthTable
	if err := json.Unmarshal(out.Bytes(), &tables); err != nil {
		t.Fatal(err)
	}
	if got := tables["jp"].Users(); strings.Join(got, ",") != "api,controller,td-jp-1" {
		t.Fatalf("jp users %v", got)
	}
}

func TestEtcdctl(t *testing.T) {
	var out bytes.Buffer
	if err := run("-", "etcdctl", strings.NewReader(deployment), &out); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"# region jp\nexport ETCDCTL_ENDPOINTS='http://etcd-jp:2379'\n",
		"etcdctl role grant-permission 'td-jp-1' readwrite '/mftiko/v1/td/td-jp-1/ack/' '/mftiko/v1/td/td-jp-1/ack0'\n",
		"etcdctl role grant-permission 'td-jp-1' readwrite '/mftiko/v1/td/td-jp-1/pubkey'\n",
		"etcdctl role grant-permission 'md-tw-1' readwrite '/mftiko/v1/md/md-tw-1/epoch'\n",
		"etcdctl role grant-permission 'controller' readwrite '/mftiko/v1/sts/sts-tw-1/demand/' '/mftiko/v1/sts/sts-tw-1/demand0'\n",
		"etcdctl user add 'api'\n",
		"etcdctl user grant-role 'sts-tw-1' 'sts-tw-1'\n",
		// api reads the keyspace and writes spec, status (E10-D040) and account. The range end is the prefix's last byte plus one.
		"etcdctl role grant-permission 'api' read '/mftiko/v1/' '/mftiko/v10'\n",
		"etcdctl role grant-permission 'api' readwrite '/mftiko/v1/sts/sts-tw-1/spec/' '/mftiko/v1/sts/sts-tw-1/spec0'\n",
		"etcdctl role grant-permission 'api' readwrite '/mftiko/v1/sts/sts-tw-1/status/' '/mftiko/v1/sts/sts-tw-1/status0'\n",
		"etcdctl role grant-permission 'api' readwrite '/mftiko/v1/td/td-jp-1/account/' '/mftiko/v1/td/td-jp-1/account0'\n",
		// The credentials of a declared source (E24-D006): the account keys of an MD instance, and nothing else of it.
		"etcdctl role grant-permission 'api' readwrite '/mftiko/v1/md/md-tw-1/account/' '/mftiko/v1/md/md-tw-1/account0'\n",
		"etcdctl role grant-permission 'md-tw-1' readwrite '/mftiko/v1/md/md-tw-1/pubkey'\n",
		"etcdctl role grant-permission 'api' readwrite '/mftiko/v1/retired/sts-tw-1'\n",
		"etcdctl role grant-permission 'sts-tw-1' read '/mftiko/v1/retired/sts-tw-1'\n",
		"etcdctl role grant-permission 'api' readwrite '/mftiko/v1/retired/td-jp-1'\n",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("missing %q", want)
		}
	}
	if strings.Index(out.String(), "# region jp") > strings.Index(out.String(), "# region tw") {
		t.Error("regions out of order")
	}
	if n := strings.Count(out.String(), "grant-permission 'api' readwrite '/mftiko/v1/md/"); n != 1 {
		t.Errorf("api has %d write grants on md-tw-1, want only its accounts", n)
	}
	for _, forbidden := range []string{
		"grant-permission 'api' readwrite '/mftiko/v1/sts/sts-tw-1/demand/",
		"grant-permission 'api' readwrite '/mftiko/v1/td/td-jp-1/ack/",
		"grant-permission 'api' readwrite '/mftiko/v1/td/td-jp-1/demand/",
		"grant-permission 'api' readwrite '/mftiko/v1/td/td-jp-1/pubkey'",
	} {
		if strings.Contains(out.String(), forbidden) {
			t.Errorf("api granted %s", forbidden)
		}
	}
}

func TestDrop(t *testing.T) {
	var out bytes.Buffer
	if err := runDrop("-", "sts-tw-1", strings.NewReader(deployment), &out); err != nil {
		t.Fatal(err)
	}
	want := "# region tw\nexport ETCDCTL_ENDPOINTS='http://etcd-tw:2379'\netcdctl user revoke-role 'sts-tw-1' 'sts-tw-1'\netcdctl user delete 'sts-tw-1'\netcdctl role delete 'sts-tw-1'\n"
	if out.String() != want {
		t.Fatalf("%q", out.String())
	}
	out.Reset()
	if err := runDrop("-", "td-jp-1", strings.NewReader(deployment), &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "export ETCDCTL_ENDPOINTS='http://etcd-jp:2379'\n") || !strings.Contains(out.String(), "etcdctl role delete 'td-jp-1'\n") {
		t.Fatalf("%q", out.String())
	}
	for _, inst := range []string{"controller", "nope"} {
		if err := runDrop("-", inst, strings.NewReader(deployment), &bytes.Buffer{}); err == nil {
			t.Errorf("%s accepted", inst)
		}
	}
	if err := run("-", "etcdctl", strings.NewReader(deployment), &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
}

func TestRegionTimeoutFields(t *testing.T) {
	in := strings.Replace(deployment, `"endpoints": ["http://etcd-tw:2379"]`,
		`"endpoints": ["http://etcd-tw:2379"], "dial_timeout": "5s", "request_timeout": "2s", "stale_after": "15s"`, 1)
	if err := run("-", "json", strings.NewReader(in), &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	bad := strings.Replace(deployment, `"endpoints": ["http://etcd-tw:2379"]`,
		`"endpoints": ["http://etcd-tw:2379"], "dial_timeout": "nope"`, 1)
	if err := run("-", "json", strings.NewReader(bad), &bytes.Buffer{}); err == nil {
		t.Fatal("bad duration accepted")
	}
}

func TestRejects(t *testing.T) {
	for name, in := range map[string]string{
		"unknown field": `{"regions": {}, "instances": {}, "planes": {}, "extra": 1}`,
		"no plane":      strings.Replace(deployment, `"md-tw-1": "md", `, "", 1),
		"not json":      `{`,
	} {
		if err := run("-", "json", strings.NewReader(in), &bytes.Buffer{}); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if err := run("-", "yaml", strings.NewReader(deployment), &bytes.Buffer{}); err == nil {
		t.Error("unknown format accepted")
	}
}
