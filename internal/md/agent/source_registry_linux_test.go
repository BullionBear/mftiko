package agent

import (
	"strings"
	"testing"
	"time"

	sessionv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1"
	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/internal/platform/agent/declared"
	"github.com/BullionBear/mftiko/internal/platform/artifact"
	"github.com/BullionBear/mftiko/internal/platform/artifact/artifacttest"
)

// A declared worker is pulled by its digest and runs from there. A digest that is not there and an artifact of
// another kind end with their reason (E24-D009).
func TestSourceFromRegistry(t *testing.T) {
	e := setup(t)
	reg := artifacttest.New(t)
	contracts, _ := artifact.WorkerContracts(artifact.KindMDConn)
	st, err := declared.New(declared.Config{
		PlainHTTPHosts: []string{reg.Addr()}, DataDir: t.TempDir(), Kind: artifact.KindMDConn, Contracts: contracts, Log: e.cfg.Log,
	})
	if err != nil {
		t.Fatal(err)
	}
	e.cfg.Sources = DeclaredSources(st)
	journal := t.TempDir() + "/journal"
	e.cfg.SourceEnv = []string{envFake + "=1", envServe + "=1", envJournal + "=" + journal}
	decl := func(c, repo, digest string) *sessionv1.SourceDecl {
		return &sessionv1.SourceDecl{Name: c, Id: strings.Repeat(c, 16), Repository: reg.Addr() + "/" + repo, Code: digest}
	}
	a := decl("a", "desk/sbe", reg.Push(t, "desk/sbe", "v1", artifact.KindMDConn, selfImage(t, "a"), nil))
	td := decl("b", "desk/td", reg.Push(t, "desk/td", "v1", artifact.KindTDAccount, selfImage(t, "b"), nil))
	none := decl("c", "desk/sbe", "sha256:"+strings.Repeat("0", 64))
	stop, done, ret := e.start()
	feed := feedKey("mark_price")
	e.putSource("s1", feed, a)
	e.putSource("s2", feed, td)
	e.putSource("s3", feed, none)
	rejected := statev1.EntryState_ENTRY_STATE_REJECTED
	if got := e.ack("s3", feed, rejected); got.GetReason() != artifact.ReasonNotFound {
		t.Errorf("missing digest: %+v", got)
	}
	slowWait(t, func() bool { ok, _, _ := e.cfg.Sources.Ready(a); return ok })
	slowWait(t, func() bool { _, _, final := e.cfg.Sources.Ready(td); return final })
	if got := e.ack("s2", feed, rejected); got.GetReason() != artifact.ReasonWrongKind {
		t.Errorf("wrong kind: %+v", got)
	}
	e.ack("s1", feed, statev1.EntryState_ENTRY_STATE_READY)
	pid := lastPID(t, journal)
	if p := exe(t, pid); !strings.Contains(p, hexOf(a.Code)) || !strings.HasSuffix(p, "/rootfs/bin/worker") {
		t.Errorf("the worker runs %s, want image %s", p, a.Code)
	}
	time.Sleep(200 * time.Millisecond) // a few more reconciles, each with a GC
	if !alive(pid) {
		t.Error("GC took a running worker")
	}
	stop()
	waitDone(t, done, ret)
}
