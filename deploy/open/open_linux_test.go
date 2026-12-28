// Package open_test runs the whole way of a session whose market data and trading end are its author's own programs
// (EPIC E24): the real API, controller, agents and shims as processes of their own, with PostgreSQL,
// a NATS server that enforces every user's permissions, and a registry. The exchanges are in this process or in the
// workers, and SYM is a stand-in.
package open_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	tdv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/td/v1"
	"github.com/BullionBear/mftiko/contract/symbol"
	"github.com/BullionBear/mftiko/exchange/exchangetest"
	"github.com/BullionBear/mftiko/internal/platform/artifact/artifacttest"
	"github.com/BullionBear/mftiko/internal/platform/conform"
	"github.com/BullionBear/mftiko/internal/platform/natsdev"
	"github.com/BullionBear/mftiko/internal/platform/pgtest"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

const (
	btc   = "Binance_Spot_BTCUSDT"
	aapl  = "Ibkr_Spot_AAPLUSD" // of a venue mftiko has no adapter for
	token = "test-token-a"
)

// Three sessions ask one MD instance for the same feed: from the built-in worker, and from two workers of their own. A
// fourth asks for a venue that only its own worker knows. Each gets its source's prices, and all of them trade one
// account, whose worker is declared too.
func TestSessionOnDeclaredWorkers(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the platform")
	}
	d := deployment(t)
	venue := d.path("venue.json") // the simulated exchange's account
	acct := d.account(venue)
	sessions := []struct {
		name, ticker string
		base         int // the price of the source; 0 is the built-in worker, whose exchange is at 100
		id           string
	}{{"builtin", btc, 0, ""}, {"mine", btc, 1000, ""}, {"other", btc, 2000, ""}, {"ibkr", aapl, 3000, ""}}
	for i := range sessions {
		s := &sessions[i]
		s.id = d.session(s.name, s.ticker, s.base, acct, i+1)
	}

	// hello buys 10 below the best bid of its feed, and cancels when the order is on the book. So the exchange ends up
	// with one cancelled order of each session, near the price of its source.
	var orders []venueOrder
	d.wait("an order of each session, cancelled", func() bool {
		orders = readOrders(t, venue)
		return len(orders) == len(sessions) && !slices.ContainsFunc(orders, func(o venueOrder) bool {
			return o.Status != tdv1.OrderStatus_ORDER_STATUS_CANCELLED
		})
	}, func() string { return fmt.Sprint(orders) })
	for _, s := range sessions {
		n, near := 0, float64(max(s.base, 100)-10)
		for _, o := range orders {
			if o.Ticker == s.ticker && o.Price > near-5 && o.Price < near+5 {
				n++
			}
		}
		if n != 1 {
			t.Errorf("session %s: %d orders of %s near %v, want 1: %+v", s.name, n, s.ticker, near, orders)
		}
	}
	for _, s := range sessions {
		d.cli(nil, "session", "end", s.id, "--yes", "--wait")
	}
}

// A database that was restored from a backup is back in time, and the hosts are not. The procedure is the one of
// docs/operations.md: the workers of the sessions that the backup has go on as they are, and those that began after it are
// stopped (E25-D011).
func TestRestore(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the platform")
	}
	for _, tool := range []string{"pg_dump", "pg_restore", "psql"} {
		if _, err := exec.LookPath(tool); err != nil && os.Getenv(pgtest.EnvRequire) == "" {
			t.Skip(err)
		}
	}
	d := deployment(t)
	acct := d.account(d.path("venue.json"))
	kept := d.session("kept", btc, 0, acct, 1)
	workers := d.workers()
	ended := d.session("ended", btc, 0, acct, 3)
	d.tool("pg_dump", "-Fc", "-f", d.path("backup"), d.pg)

	d.cli(nil, "session", "end", ended, "--yes", "--wait")
	lost := d.session("lost", btc, 0, acct, 2)
	d.stop("sts1") // the next term's epoch is one that the shims get to know and the backup does not have
	d.start("sts1")
	before := d.waitInstances()

	for _, as := range []string{"sts1", "md1", "td1", "controller", "api"} {
		d.stop(as)
	}
	admin := strings.Replace(d.pg, "/mftiko?", "/postgres?", 1)
	d.tool("psql", "-v", "ON_ERROR_STOP=1", "-c", "DROP DATABASE mftiko WITH (FORCE)", "-c", "DROP ROLE controller, md1, td1, sts1",
		"-c", "CREATE DATABASE mftiko", admin)
	d.tool("pg_restore", "--exit-on-error", "-d", d.pg, d.path("backup"))
	d.once("mftiko-store", "-database", d.pg, "restored")
	d.once("mftiko-store", "-database", d.pg, "roles", "-in", d.path("deployment.json"), "-apply", "-secrets", d.path("pg"))

	// The backup says that a session runs which ended since. An agent would start it again, as after a reboot of its host:
	// it is ended before any agent runs.
	d.start("api")
	var active struct {
		Items []struct {
			ID string `json:"id"`
		} `json:"items"`
	}
	d.wait("the API", func() bool {
		out, err := d.try("session", "list", "-active", "true", "-o", "json")
		return err == nil && json.Unmarshal(out, &active) == nil && len(active.Items) > 0
	}, func() string { return fmt.Sprint(active) })
	var gone []string
	for _, s := range active.Items {
		if _, err := os.Stat(filepath.Join(d.path("sts1"), "run/sts", state.WorkerHash("sts/"+s.ID)+".sock")); err != nil {
			gone = append(gone, s.ID)
			d.cli(nil, "session", "end", s.ID, "--yes")
		}
	}
	if !slices.Equal(gone, []string{ended}) {
		t.Fatalf("sessions without a worker: %v, want %s", gone, ended)
	}
	for _, as := range []string{"controller", "md1", "td1", "sts1"} {
		d.start(as)
	}

	for name, epoch := range d.waitInstances() {
		if epoch <= before[name] {
			t.Errorf("%s is at epoch %d, and was at %d before the restore", name, epoch, before[name])
		}
	}
	d.wait("the workers of the backup, and no other", func() bool { return maps.Equal(d.workers(), workers) },
		func() string { return fmt.Sprintf("%v, want %v", d.workers(), workers) })
	var got struct {
		Status struct {
			Phase       string `json:"phase"`
			Incarnation int    `json:"incarnation"`
		} `json:"status"`
	}
	d.cli(&got, "session", "show", kept)
	if got.Status.Phase != "running" || got.Status.Incarnation != 1 {
		t.Fatalf("the session of the backup: %+v", got.Status)
	}
	d.wait("the session that ended after the backup", func() bool {
		d.cli(&got, "session", "show", ended)
		return got.Status.Phase == "done" || got.Status.Phase == "failed"
	}, func() string { return fmt.Sprintf("%+v", got.Status) })
	if out, err := d.try("session", "show", lost, "-o", "json"); err == nil {
		t.Fatalf("the session that began after the backup: %s", out)
	}
	d.cli(nil, "session", "end", kept, "--yes", "--wait")
	d.session("next", btc, 0, acct, 2)
}

type venueOrder struct {
	Ticker string           `json:"ticker"`
	Price  float64          `json:"price"`
	Status tdv1.OrderStatus `json:"status"`
}

func readOrders(t *testing.T, path string) []venueOrder {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil // the worker has not started
	}
	var a struct {
		Orders []venueOrder `json:"orders"`
	}
	if err := json.Unmarshal(b, &a); err != nil {
		t.Fatal(err)
	}
	return a.Orders
}

// ---------- the deployment ----------

type stack struct {
	t                  *testing.T
	dir, bin, registry string
	pg                 string // the DSN of its owner
	servers            map[string]*server
}

// server is a process of the platform that a test may stop and start again.
type server struct {
	name string // the binary
	env  []string
	args []string
	cmd  *exec.Cmd // nil while it is stopped
}

func (d *stack) path(name string) string { return filepath.Join(d.dir, name) }

func (d *stack) file(name, content string) {
	d.t.Helper()
	if err := os.WriteFile(d.path(name), []byte(content), 0o600); err != nil {
		d.t.Fatal(err)
	}
}

func must[T any](t *testing.T) func(T, error) T {
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

// deployment builds the platform and starts it: one region, one instance of each plane.
func deployment(t *testing.T) *stack {
	t.Helper()
	pg := pgtest.Start(t)                                 // it skips when there is no postgres
	dir := must[string](t)(os.MkdirTemp("/tmp", "open-")) // the shims' sockets need a short path
	d := &stack{t: t, dir: dir, bin: filepath.Join(dir, "bin"), registry: artifacttest.New(t).Addr(), pg: pg.DSN(), servers: map[string]*server{}}
	t.Cleanup(func() { killUnder(dir); os.RemoveAll(dir) })
	root := must[string](t)(filepath.Abs("../.."))
	build := exec.Command("go", "build", "-o", d.bin+"/")
	for _, p := range []string{"", "-api", "-controller", "-sts-agent", "-md-agent", "-td-agent", "-shim", "-md-conn", "-td-account", "-migrate", "-store", "-seal", "-pack"} {
		build.Args = append(build.Args, "./cmd/mftiko"+p)
	}
	build.Args = append(build.Args, "./examples/strategies/hello", "./examples/md/go", "./examples/td/paper")
	build.Dir = root
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}

	instances := map[string]state.Plane{"md1": state.PlaneMD, "td1": state.PlaneTD, "sts1": state.PlaneSTS}
	regions := map[string]string{"controller": "tw"}
	for name := range instances {
		regions[name] = "tw"
	}
	d.file("deployment.json", string(must[[]byte](t)(json.Marshal(map[string]any{"instances": regions, "planes": instances}))))
	d.once("mftiko-migrate", "-database", d.pg, "up")
	if err := os.Mkdir(d.path("pg"), 0o700); err != nil {
		t.Fatal(err)
	}
	d.once("mftiko-store", "-database", d.pg, "roles", "-in", d.path("deployment.json"), "-apply", "-secrets", d.path("pg"))

	nats := must[*conform.NATS](t)(conform.StartNATS(natsdev.Options{MDInsts: []string{"md1"}}))
	t.Cleanup(nats.Close)
	symCtx, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	sym := must[*conform.SYM](t)(conform.StartSYM(symCtx, nats, nil, []symbol.Info{
		{
			UID: 1001, Ticker: must[symbol.UniversalTicker](t)(symbol.Parse(btc)), ExchTicker: "BTCUSDT", Base: "BTC", Quote: "USDT",
			Status: symbol.Tradable, Filters: symbol.Filters{symbol.PriceTick: 0.01, symbol.QtyStep: 0.00001, symbol.MinQty: 0.00001},
		},
		{
			UID: 1002, Ticker: must[symbol.UniversalTicker](t)(symbol.Parse(aapl)), ExchTicker: "AAPL", Base: "AAPL", Quote: "USD",
			Status: symbol.Tradable, Filters: symbol.Filters{symbol.PriceTick: 0.01, symbol.QtyStep: 0.001},
		},
	}))
	t.Cleanup(sym.Close)
	binance := httptest.NewServer(exchangetest.NewBinanceSpot())
	t.Cleanup(binance.Close)

	d.once("mftiko-seal", "keygen", "-key", d.path("seal.key"))
	listen := freeAddr(t)
	sum := sha256.Sum256([]byte(token))
	d.file("api.json", string(must[[]byte](t)(json.Marshal(map[string]any{
		"users": []any{map[string]any{"name": "dev", "token_sha256": hex.EncodeToString(sum[:])}},
		"allow": []string{d.registry}, "plain_http_hosts": []string{d.registry}, "listen": listen,
	}))))
	if err := os.MkdirAll(d.path(".config/mftiko"), 0o700); err != nil {
		t.Fatal(err)
	}
	d.file(".config/mftiko/config.yaml", "contexts:\n  test:\n    url: http://"+listen+"/api/v1\n    insecure_http: true\n")

	secret := func(b byte) string { return base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{b}, 32)) }
	d.run("mftiko-api", "api", []string{
		"MFTIKO_POSTGRES_DSN=" + d.pg, "MFTIKO_COOKIE_KEY=" + secret(1), "MFTIKO_ACCOUNT_KEYS=v1:" + secret(2),
	}, "-in", d.path("deployment.json"), "-config", d.path("api.json"))
	d.run("mftiko-controller", "controller", d.store("controller"), "-in", d.path("deployment.json"))
	agent := func(plane, name string, args ...string) {
		work := d.path(name)
		if err := os.Mkdir(work, 0o700); err != nil {
			t.Fatal(err)
		}
		d.run("mftiko-"+plane+"-agent", name, d.store(name), append([]string{
			"-instance", name, "-topology", d.path("deployment.json"), "-work-dir", work, "-data", work, "-shim", d.bin + "/mftiko-shim",
			"-nats", nats.URL(), "-nats-account", nats.Manifest.Account, "-plain-http-hosts", d.registry,
		}, args...)...)
	}
	d.file("md-ws.json", `{"Binance":"ws`+strings.TrimPrefix(binance.URL, "http")+`/stream"}`)
	d.file("md-rest.json", `{"Binance":"`+binance.URL+`"}`)
	signing := nats.File(nats.Manifest.SigningKeyFile)
	agent("md", "md1", "-conn", d.bin+"/mftiko-md-conn", "-nats-creds", nats.File(nats.Manifest.MD[0].Creds),
		"-source-signing-key", nats.File(nats.Manifest.MDSources[0].SigningKeyFile),
		"-endpoints", d.path("md-ws.json"), "-rest-endpoints", d.path("md-rest.json"))
	agent("td", "td1", "-account", d.bin+"/mftiko-td-account", "-nats-signing-key", signing, "-seal-key", d.path("seal.key"), "-declared-workers", "true")
	agent("sts", "sts1", "-nats-signing-key", signing, "-log-listen", "")
	d.waitInstances()
	return d
}

// waitInstances waits until the controller and every agent hold their lease, and returns the epochs.
func (d *stack) waitInstances() map[string]int64 {
	d.t.Helper()
	epochs := map[string]int64{}
	var last string
	d.wait("every instance", func() bool {
		var got struct {
			Items []struct {
				Name  string `json:"name"`
				Agent *struct {
					Epoch     int64 `json:"epoch"`
					LastKnown bool  `json:"last_known"`
				} `json:"agent"`
			} `json:"items"`
		}
		out, err := d.try("instance", "list", "-o", "json")
		last = fmt.Sprintf("%s %v", out, err)
		if err != nil || json.Unmarshal(out, &got) != nil {
			return false
		}
		clear(epochs)
		for _, it := range got.Items {
			if it.Agent != nil && !it.Agent.LastKnown {
				epochs[it.Name] = it.Agent.Epoch
			}
		}
		return epochs["md1"] > 0 && epochs["td1"] > 0 && epochs["sts1"] > 0
	}, func() string { return last })
	return epochs
}

// account pushes the programs that the sessions of these tests use, and creates the account they trade: on the simulated
// exchange that keeps its state in the file venue.
func (d *stack) account(venue string) int64 {
	d.t.Helper()
	d.file("td.json", fmt.Sprintf(`{"state": %q, "prices": {%q: 100000, %q: 100000}}`, venue, btc, aapl))
	d.file("key", "test-key-a")
	d.file("secret", "test-secret-a")
	d.push("strategies/hello", "", "hello")
	d.push("desk/md", "md.conn", "go")
	d.push("desk/td", "td.account", "paper")
	var acct struct {
		APIID int64 `json:"api_id"`
	}
	d.cli(&acct, "account", "create", "-name", "main", "-kind", "Paper", "-exchange", "paper", "-exch-account-uid", "u1",
		"-key-type", "hmac", "-key-file", d.path("key"), "-secret-file", d.path("secret"),
		"-worker", d.registry+"/desk/td:v1", "-worker-params", d.path("td.json"))
	return acct.APIID
}

// session creates a session of hello and waits until it runs. base is the price of its own source, 0 the built-in worker.
func (d *stack) session(name, ticker string, base int, acct int64, algo int) string {
	d.t.Helper()
	feed := "orderbook_delta." + ticker
	spec := map[string]any{
		"name": name, "sts_instance": "sts1", "strategy": map[string]any{"repository": d.registry + "/strategies/hello", "ref": "v1"},
		"params":   map[string]any{"tickers": []string{ticker}, "api_id": acct, "algo_id": algo, "offset": 10, "qty": 0.002},
		"feeds":    []any{map[string]any{"feed": feed, "md_instance": "md1"}},
		"accounts": []any{map[string]any{"name": "main", "api_id": acct, "algo_ids": []int{algo}, "td_instance": "td1"}},
		"restart":  map[string]any{"mode": "never"},
	}
	if base != 0 {
		spec["feeds"] = []any{map[string]any{"feed": feed, "md_instance": "md1", "source": "own"}}
		spec["sources"] = []any{map[string]any{"name": "own", "repository": d.registry + "/desk/md", "ref": "v1", "params": map[string]any{"base": base}}}
	}
	d.file(name+".json", string(must[[]byte](d.t)(json.Marshal(spec))))
	var got struct {
		ID string `json:"id"`
	}
	d.cli(&got, "session", "create", "-f", d.path(name+".json"), "--wait", "running")
	return got.ID
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l := must[net.Listener](t)(net.Listen("tcp", "127.0.0.1:0"))
	defer l.Close()
	return l.Addr().String()
}

// once runs a command to its end.
func (d *stack) once(name string, args ...string) {
	d.t.Helper()
	if out, err := exec.Command(filepath.Join(d.bin, name), args...).CombinedOutput(); err != nil {
		d.t.Fatalf("%s: %v\n%s", name, err, out)
	}
}

// tool runs a program of PostgreSQL's.
func (d *stack) tool(name string, args ...string) {
	d.t.Helper()
	if out, err := exec.Command(name, args...).CombinedOutput(); err != nil {
		d.t.Fatalf("%s: %v\n%s", name, err, out)
	}
}

// workers is the shims and the workers, by pid: what goes on while the servers are stopped.
func (d *stack) workers() map[int]string {
	out := under(d.dir)
	for _, s := range d.servers {
		if s.cmd != nil {
			delete(out, s.cmd.Process.Pid)
		}
	}
	return out
}

// under is the processes whose binary is below dir, by pid.
func under(dir string) map[int]string {
	out := map[int]string{}
	exes, _ := filepath.Glob("/proc/[0-9]*/exe")
	for _, exe := range exes {
		if to, err := os.Readlink(exe); err == nil && strings.HasPrefix(to, dir+"/") {
			if pid, err := strconv.Atoi(filepath.Base(filepath.Dir(exe))); err == nil {
				out[pid] = filepath.Base(to)
			}
		}
	}
	return out
}

// killUnder ends the shims and the workers, which outlive their agents on purpose.
func killUnder(dir string) {
	for pid := range under(dir) {
		syscall.Kill(pid, syscall.SIGKILL) //nolint:errcheck // it has ended
	}
}

// store is the environment of the server that has role at Postgres.
func (d *stack) store(role string) []string {
	d.t.Helper()
	u := must[*url.URL](d.t)(url.Parse(d.pg))
	secret := must[[]byte](d.t)(os.ReadFile(filepath.Join(d.path("pg"), role)))
	u.User = url.UserPassword(role, strings.TrimSpace(string(secret)))
	return []string{"MFTIKO_POSTGRES_DSN=" + u.String()}
}

// run starts a server, and ends it with the test.
func (d *stack) run(name, as string, env []string, args ...string) {
	d.t.Helper()
	d.servers[as] = &server{name: name, env: env, args: args}
	d.t.Cleanup(func() {
		d.stop(as)
		if d.t.Failed() {
			b, _ := os.ReadFile(d.path(as + ".log"))
			d.t.Logf("%s:\n%s", name, b[max(0, len(b)-6000):])
		}
	})
	d.start(as)
}

func (d *stack) start(as string) {
	d.t.Helper()
	s := d.servers[as]
	log := must[*os.File](d.t)(os.OpenFile(d.path(as+".log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600))
	defer log.Close()
	cmd := exec.Command(filepath.Join(d.bin, s.name), s.args...)
	cmd.Env = append(os.Environ(), s.env...)
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		d.t.Fatal(err)
	}
	s.cmd = cmd
}

// stop is what systemctl stop does. A server that is not running is left.
func (d *stack) stop(as string) {
	s := d.servers[as]
	if s.cmd == nil {
		return
	}
	s.cmd.Process.Signal(syscall.SIGTERM) //nolint:errcheck // it may have ended
	done := make(chan struct{})
	go func() { s.cmd.Wait(); close(done) }() //nolint:errcheck // it was told to end
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		s.cmd.Process.Kill() //nolint:errcheck // as above
		<-done
	}
	s.cmd = nil
}

// push packs a built program and pushes it as v1.
func (d *stack) push(repository, kind, name string) {
	d.t.Helper()
	args := []string{"-bin", filepath.Join(d.bin, name), "-name", name, "-repo", d.registry + "/" + repository, "-tag", "v1", "-plain-http"}
	if kind != "" {
		args = append([]string{"-kind", kind}, args...)
	}
	d.once("mftiko-pack", args...)
}

func (d *stack) try(args ...string) ([]byte, error) {
	cmd := exec.Command(filepath.Join(d.bin, "mftiko"), args...)
	cmd.Env = append(os.Environ(), "MFTIKO_TOKEN="+token, "MFTIKO_CONTEXT=test", "HOME="+d.dir)
	var errs bytes.Buffer
	cmd.Stderr = &errs
	out, err := cmd.Output()
	if err != nil {
		err = fmt.Errorf("%w: %s", err, errs.String())
	}
	return out, err
}

// cli runs mftiko and decodes what it prints into v.
func (d *stack) cli(v any, args ...string) {
	d.t.Helper()
	out, err := d.try(append(args, "-o", "json")...)
	if err != nil {
		d.t.Fatalf("mftiko %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	if v == nil {
		return
	}
	if err := json.Unmarshal(out, v); err != nil {
		d.t.Fatalf("mftiko %s: %v\n%s", strings.Join(args, " "), err, out)
	}
}

func (d *stack) wait(what string, ok func() bool, last func() string) {
	d.t.Helper()
	for deadline := time.Now().Add(60 * time.Second); !ok(); time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			d.t.Fatalf("timed out waiting for %s; last %s", what, last())
		}
	}
}
