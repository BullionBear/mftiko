package agent

import (
	"bufio"
	"encoding/json"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/internal/platform/agent/declared"
	"github.com/BullionBear/mftiko/internal/platform/artifact"
	"github.com/BullionBear/mftiko/internal/platform/artifact/artifacttest"
	"github.com/BullionBear/mftiko/internal/platform/sealbox"
	"github.com/BullionBear/mftiko/internal/platform/state"

	"github.com/rs/zerolog"
)

// started is one line of the workers' journal.
type started struct {
	PID     int
	Version string
}

func (e *env) starts() (out []started) {
	f, err := os.Open(e.journal)
	if err != nil {
		return nil
	}
	defer f.Close()
	for sc := bufio.NewScanner(f); sc.Scan(); {
		var s started
		if json.Unmarshal(sc.Bytes(), &s) == nil {
			out = append(out, s)
		}
	}
	return out
}

func (e *env) last() started {
	s := e.starts()
	if len(s) == 0 {
		return started{}
	}
	return s[len(s)-1]
}

// A declared worker through its life, with a real etcd, registry, artifact store and shim (E24-D025).
func TestDeclaredWorkerLife(t *testing.T) {
	e := setup(t)
	reg := artifacttest.New(t)
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	bin, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	push := func(version string) string {
		return reg.Push(t, "desk/td", version, artifact.KindTDAccount, append(bin[:len(bin):len(bin)], version...), map[string]string{envVersion: version})
	}
	v1, v2 := push("v1"), push("v2")
	missing := "sha256:" + strings.Repeat("0", 64)
	sealed, err := sealbox.SealCredentials(e.key.Public(), 42, "Fake", sealbox.Credentials{KeyType: "hmac", Key: apiKey, Secret: "s"})
	if err != nil {
		t.Fatal(err)
	}
	declare := func(code string) {
		a := &statev1.Account{Name: "a", Kind: "Fake", SealedCredentials: sealed, Enabled: true}
		if code != "" {
			a.Worker = &statev1.AccountWorker{Repository: reg.Addr() + "/desk/td", Code: code}
		}
		e.put(state.AccountKey(state.PlaneTD, testInst, 42), a)
	}
	const ready, rejected = statev1.EntryState_ENTRY_STATE_READY, statev1.EntryState_ENTRY_STATE_REJECTED

	// Not enabled: nothing is pulled, and nothing runs.
	stop, done, ret := e.start()
	declare(v1)
	e.demand("s1", 42)
	e.ack("s1", 42, rejected, ReasonWorkersOff)
	stop()
	waitDone(t, done, ret)

	data := t.TempDir()
	enabled := func() Config {
		contracts, _ := artifact.WorkerContracts(artifact.KindTDAccount)
		st, err := declared.New(declared.Config{
			PlainHTTPHosts: []string{reg.Addr()}, DataDir: data, Kind: artifact.KindTDAccount, Contracts: contracts, Log: zerolog.Nop(),
		})
		if err != nil {
			t.Fatal(err)
		}
		cfg := e.cfg
		cfg.Workers = DeclaredWorkers(st)
		return cfg
	}

	// From here on there is never more than one live worker of the account: two would send orders twice.
	var twice atomic.Bool
	end := make(chan struct{})
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		for {
			select {
			case <-end:
				return
			case <-time.After(2 * time.Millisecond):
			}
			n := 0
			for _, s := range e.starts() {
				if alive(s.PID) && !zombie(s.PID) {
					n++
				}
			}
			if n > 1 {
				twice.Store(true)
			}
		}
	}()

	stop, done, ret = e.startWith(enabled())
	declare(missing)
	e.ack("s1", 42, rejected, artifact.ReasonNotFound)
	if n := len(e.starts()); n != 0 {
		t.Fatalf("%d workers started before there was one to start", n)
	}
	declare(v1)
	e.ack("s1", 42, ready, "")
	first := e.last()
	if first.Version != "v1" {
		t.Fatalf("started %+v", first)
	}

	// A digest that is not there does not take the account offline.
	declare(missing)
	e.ack("s1", 42, ready, "worker_update: "+artifact.ReasonNotFound)
	if e.last() != first || !alive(first.PID) {
		t.Fatalf("the worker was replaced by one that does not exist: %+v", e.starts())
	}

	// Neither does a new agent in that state, nor the old worker's crash.
	stop()
	waitDone(t, done, ret)
	stop, done, ret = e.startWith(enabled())
	e.wait("the new agent's record", func() bool { return e.record() != nil })
	time.Sleep(500 * time.Millisecond)
	e.ack("s1", 42, ready, "worker_update: "+artifact.ReasonNotFound)
	if e.last() != first || !alive(first.PID) {
		t.Fatalf("a new agent replaced the worker: %+v", e.starts())
	}
	declare(v1) // it now knows how to start this one
	e.ack("s1", 42, ready, "")
	declare(missing)
	e.ack("s1", 42, ready, "worker_update: "+artifact.ReasonNotFound)
	if err := syscall.Kill(first.PID, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	e.wait("v1 again after a crash", func() bool { s := e.last(); return s.PID != first.PID && s.Version == "v1" })
	e.ack("s1", 42, ready, "worker_update: "+artifact.ReasonNotFound)

	declare(v2)
	e.wait("v2", func() bool { return e.last().Version == "v2" })
	e.ack("s1", 42, ready, "")
	declare("")
	e.wait("the built-in worker", func() bool { return e.last().Version == "" })
	e.ack("s1", 42, ready, "")

	close(end)
	<-watched
	if twice.Load() {
		t.Error("two workers of one account were alive at the same time")
	}
	stop()
	waitDone(t, done, ret)
}

// zombie reports a process that has ended and waits to be reaped.
func zombie(pid int) bool {
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return true
	}
	_, rest, ok := strings.Cut(string(b), ") ")
	return ok && strings.HasPrefix(rest, "Z")
}
