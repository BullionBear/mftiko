package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"google.golang.org/protobuf/proto"

	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/internal/platform/kv"
	"github.com/BullionBear/mftiko/internal/platform/kv/kvtest"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// envChild makes the re-executed test binary run mftiko-controller instead of the tests.
const envChild = "MFTIKO_CONTROLLER_CHILD"

// shared is the one Postgres of these tests, each of which takes a store of its own on it.
var shared kvtest.Shared

func TestMain(m *testing.M) {
	if os.Getenv(envChild) == "1" {
		main()
		return
	}
	code := m.Run()
	shared.Close()
	os.Exit(code)
}

// pollInterval is how often a condition is sampled. It is not the bound.
const pollInterval = 20 * time.Millisecond

func until(t *testing.T, within time.Duration, what string, cond func() error) {
	t.Helper()
	deadline := time.Now().Add(within)
	var last error
	for {
		last = cond()
		if last == nil {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("waited %s for %s; last: %v", within, what, last)
		}
		time.Sleep(pollInterval)
	}
}

func TestReadDeployment(t *testing.T) {
	const body = `{
	  "instances": {"controller": "tw", "md-tw-1": "tw", "md-jp-1": "jp"},
	  "planes": {"md-tw-1": "md", "md-jp-1": "md"}
	}`
	topo, planes, err := readDeployment("-", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if topo.Instances["md-jp-1"] != "jp" {
		t.Fatalf("%+v", topo)
	}
	if planes["md-tw-1"] != state.PlaneMD || planes["md-jp-1"] != state.PlaneMD {
		t.Fatalf("planes %+v", planes)
	}
	for name, in := range map[string]string{
		"unknown field":              `{"instances":{"controller":"tw"},"extra":1}`,
		"not json":                   `{`,
		"a deployment of before E25": `{"endpoints":["http://127.0.0.1:1"],"instances":{"controller":"tw"}}`,
	} {
		if _, _, err := readDeployment("-", strings.NewReader(in)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if err := run(t.Context(), "", "postgres://127.0.0.1:1/x", zerolog.Nop()); err == nil {
		t.Fatal("missing -in accepted")
	}
}

func TestRunRequiresStore(t *testing.T) {
	body := `{"instances":{"controller":"tw"},"planes":{}}`
	path := filepath.Join(t.TempDir(), "deploy.json")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := run(t.Context(), path, "", zerolog.Nop()); err == nil {
		t.Fatal("started without a store")
	}
}

func topology() state.Topology {
	return state.Topology{
		Instances: map[string]string{state.ControllerInstance: "tw", "md-tw-1": "tw"},
	}
}

func applyAuth(t *testing.T, topo state.Topology, srv *kvtest.Server) {
	t.Helper()
	planes := map[string]state.Plane{}
	for inst := range topo.Instances {
		if inst == state.ControllerInstance {
			continue
		}
		planes[inst] = state.PlaneMD
	}
	roles, err := state.StoreRoles(topo, planes)
	if err != nil {
		t.Fatal(err)
	}
	srv.Apply(t, roles)
}

func writeDeploy(t *testing.T, topo state.Topology) string {
	t.Helper()
	planes := map[string]state.Plane{}
	for inst := range topo.Instances {
		if inst == state.ControllerInstance {
			continue
		}
		planes[inst] = state.PlaneMD
	}
	b, err := json.Marshal(deployment{Topology: topo, Planes: planes})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "deploy.json")
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

type safeBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *safeBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *safeBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

type child struct {
	t    *testing.T
	cmd  *exec.Cmd
	out  *safeBuf
	done chan struct{}

	mu       sync.Mutex
	finished bool
	waitErr  error
}

func startChild(t *testing.T, deploy, dsn string) *child {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	buf := &safeBuf{}
	cmd := exec.Command(exe, "-in", deploy)
	cmd.Env = append(os.Environ(), envChild+"=1", kv.EnvDSN+"="+dsn)
	cmd.Stdout = buf
	cmd.Stderr = buf
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	c := &child{t: t, cmd: cmd, out: buf, done: make(chan struct{})}
	go func() {
		err := cmd.Wait()
		c.mu.Lock()
		c.finished = true
		c.waitErr = err
		c.mu.Unlock()
		close(c.done)
	}()
	t.Cleanup(func() {
		if c.cmd.Process != nil {
			c.cmd.Process.Kill()
		}
		select {
		case <-c.done:
		case <-time.After(10 * time.Second):
		}
		if t.Failed() {
			t.Logf("controller output:\n%s", c.out.String())
		}
	})
	return c
}

func (c *child) signal(sig syscall.Signal) {
	c.t.Helper()
	if err := c.cmd.Process.Signal(sig); err != nil {
		c.t.Fatal(err)
	}
}

func (c *child) result() (error, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.finished {
		return nil, false
	}
	return c.waitErr, true
}

func (c *child) exitCode(within time.Duration) int {
	c.t.Helper()
	select {
	case <-c.done:
	case <-time.After(within):
		c.t.Fatalf("still running after %s\n%s", within, c.out.String())
	}
	err, _ := c.result()
	if err == nil {
		return 0
	}
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode()
	}
	c.t.Fatal(err)
	return -1
}

func (c *child) running() bool {
	c.t.Helper()
	_, done := c.result()
	return !done
}

var (
	clientMu sync.Mutex
	clients  = map[*kvtest.Server]*kv.Client{}
)

func client(t *testing.T, srv *kvtest.Server) *kv.Client {
	t.Helper()
	clientMu.Lock()
	defer clientMu.Unlock()
	if c := clients[srv]; c != nil {
		return c
	}
	c := srv.Client(t)
	clients[srv] = c
	t.Cleanup(func() {
		clientMu.Lock()
		delete(clients, srv)
		clientMu.Unlock()
	})
	return c
}

func recordOf(t *testing.T, ctx context.Context, srv *kvtest.Server) (*statev1.AgentRecord, bool) {
	t.Helper()
	resp, err := client(t, srv).Get(ctx, state.AgentKey(state.PlaneCtl, state.ControllerInstance))
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Kvs) == 0 {
		return nil, false
	}
	rec := &statev1.AgentRecord{}
	if err := proto.Unmarshal(resp.Kvs[0].Value, rec); err != nil {
		t.Fatal(err)
	}
	return rec, true
}

// Two processes, one home: only the leader's AgentRecord is written. The other waits
// in Campaign. SIGTERM resigns and exits 0, and the waiter then becomes leader.
func TestTwoProcessesOneLeader(t *testing.T) {
	ctx := t.Context()
	srv := shared.Take(t)
	topo := topology()
	applyAuth(t, topo, srv)
	deploy := writeDeploy(t, topo)

	dsn := srv.DSNAs(state.ControllerInstance)
	a := startChild(t, deploy, dsn)
	var first *statev1.AgentRecord
	until(t, 30*time.Second, "the first process writes its record", func() error {
		rec, ok := recordOf(t, ctx, srv)
		if !ok || rec.GetEpoch() < 1 {
			return errors.New("no record")
		}
		first = rec
		return nil
	})
	b := startChild(t, deploy, kvtest.Named(dsn, "b"))
	until(t, 20*time.Second, "the second process is waiting in Campaign", func() error {
		if !b.running() {
			return errors.New("second process exited")
		}
		if !srv.Connected(t, "b") {
			return errors.New("the second process is not connected")
		}
		rec, ok := recordOf(t, ctx, srv)
		if !ok || rec.GetStartedAtNs() != first.GetStartedAtNs() || rec.GetEpoch() != first.GetEpoch() {
			return fmt.Errorf("record changed: %+v", &rec)
		}
		return nil
	})

	a.signal(syscall.SIGTERM)
	if code := a.exitCode(20 * time.Second); code != 0 {
		t.Fatalf("SIGTERM exit %d", code)
	}
	until(t, 30*time.Second, "the waiting process becomes leader", func() error {
		rec, ok := recordOf(t, ctx, srv)
		if !ok || rec.GetEpoch() != first.GetEpoch()+1 {
			return fmt.Errorf("record %+v present %v", &rec, ok)
		}
		return nil
	})
	if !b.running() {
		t.Fatal("leader exited")
	}
	b.signal(syscall.SIGTERM)
	if code := b.exitCode(20 * time.Second); code != 0 {
		t.Fatalf("second SIGTERM exit %d", code)
	}
	until(t, 10*time.Second, "the record is gone", func() error {
		if _, ok := recordOf(t, ctx, srv); ok {
			return errors.New("record still there")
		}
		return nil
	})
}

func TestSessionLostExitsNonZero(t *testing.T) {
	ctx := t.Context()
	srv := shared.Take(t)
	topo := topology()
	applyAuth(t, topo, srv)
	c := startChild(t, writeDeploy(t, topo), srv.DSNAs(state.ControllerInstance))
	until(t, 30*time.Second, "the process writes its record", func() error {
		if _, ok := recordOf(t, ctx, srv); !ok {
			return errors.New("no record")
		}
		return nil
	})
	srv.RunOut(t, state.ControllerInstance)
	if code := c.exitCode(20 * time.Second); code == 0 {
		t.Fatal("exited 0 after its lease ran out")
	}
	until(t, 10*time.Second, "the record is gone", func() error {
		if _, ok := recordOf(t, ctx, srv); ok {
			return errors.New("record still there")
		}
		return nil
	})
}
