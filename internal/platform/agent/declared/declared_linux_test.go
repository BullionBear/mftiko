package declared

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/BullionBear/mftiko/internal/platform/artifact"
	"github.com/BullionBear/mftiko/internal/platform/artifact/artifacttest"
)

func binary(t *testing.T, tail string) []byte {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	return append(b, tail...)
}

func open(t *testing.T, reg *artifacttest.Registry, now func() time.Time) *Store {
	t.Helper()
	contracts, _ := artifact.WorkerContracts(artifact.KindMDConn)
	s, err := New(Config{
		PlainHTTPHosts: []string{reg.Addr()}, DataDir: t.TempDir(), Kind: artifact.KindMDConn, Contracts: contracts,
		Log: zerolog.Nop(), Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return s
}

func wait(t *testing.T, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(60 * time.Second); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
	}
}

func TestStorePullsAndCollects(t *testing.T) {
	reg := artifacttest.New(t)
	s := open(t, reg, nil)
	a := Ref{reg.Addr() + "/desk/a", reg.Push(t, "desk/a", "v1", artifact.KindMDConn, binary(t, "a"), map[string]string{"X": "1"})}
	b := Ref{reg.Addr() + "/desk/b", reg.Push(t, "desk/b", "v1", artifact.KindMDConn, binary(t, "b"), nil)}
	if ok, why, perm := s.Ready(a); ok || why != ReasonPulling || perm {
		t.Fatalf("before Want: %v %q %v", ok, why, perm)
	}
	s.Want([]Ref{a, b})
	wait(t, func() bool { x, _, _ := s.Ready(a); y, _, _ := s.Ready(b); return x && y })
	l, err := s.Launch(a, []string{"MFTIKO_NATS_URL=u"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(l.Path, "/rootfs/bin/worker") || strings.Join(l.Env, " ") != "X=1 MFTIKO_NATS_URL=u" {
		t.Fatalf("launch %v", l)
	}
	// b is no longer named: its rootfs goes, a's stays.
	s.Want([]Ref{a})
	if err := s.GC(); err != nil {
		t.Fatal(err)
	}
	left, err := filepath.Glob(filepath.Join(s.cfg.DataDir, "artifacts", "*"))
	if err != nil || len(left) != 1 || !strings.Contains(left[0], strings.TrimPrefix(a.Digest, "sha256:")) {
		t.Fatalf("after GC: %v %v", left, err)
	}
	if _, err := os.Stat(l.Path); err != nil {
		t.Fatal(err)
	}
}

func TestStoreReasons(t *testing.T) {
	reg := artifacttest.New(t)
	var clock atomic.Int64
	clock.Store(int64(1000 * time.Second))
	s := open(t, reg, func() time.Time { return time.Unix(0, clock.Load()) })
	missing := Ref{reg.Addr() + "/desk/a", "sha256:" + strings.Repeat("0", 64)}
	account := Ref{reg.Addr() + "/desk/td", reg.Push(t, "desk/td", "v1", artifact.KindTDAccount, binary(t, "td"), nil)}
	s.Want([]Ref{missing, account})
	settled := func(r Ref, want string, perm bool) {
		t.Helper()
		wait(t, func() bool { _, why, _ := s.Ready(r); return why != ReasonPulling })
		if ok, why, p := s.Ready(r); ok || why != want || p != perm {
			t.Fatalf("%v %q %v, want %q %v", ok, why, p, want, perm)
		}
	}
	settled(missing, artifact.ReasonNotFound, true)
	settled(account, artifact.ReasonWrongKind, true)
	if _, err := s.Launch(account, nil); err == nil {
		t.Fatal("launched a td.account")
	}

	// A registry that is down passes, so the reason is not permanent, and the pull is tried again after the backoff.
	late := Ref{reg.Addr() + "/desk/late", reg.Push(t, "desk/late", "v1", artifact.KindMDConn, binary(t, "late"), nil)}
	reg.SetDown(true)
	s.Want([]Ref{late})
	settled(late, artifact.ReasonUnavailable, false)
	reg.SetDown(false)
	s.Want([]Ref{late})
	if ok, why, _ := s.Ready(late); ok || why != artifact.ReasonUnavailable {
		t.Fatalf("retried before the backoff: %v %q", ok, why)
	}
	clock.Add(int64(time.Minute))
	s.Want([]Ref{late})
	wait(t, func() bool { ok, _, _ := s.Ready(late); return ok })
}

// GC between two layer downloads keeps the layers the pull already has, and nothing is held afterwards (E09-D101).
func TestStoreGCDuringDownload(t *testing.T) {
	reg := artifacttest.New(t)
	s := open(t, reg, nil)
	image, layers := reg.PutLayers(t, "desk/a", "v1", artifact.Manifest{
		Schema: artifact.Schema, Kind: artifact.KindMDConn, Name: "a", Runtime: "go",
		OS: runtime.GOOS, Arch: runtime.GOARCH, Entrypoint: []string{"one"}, Contracts: s.cfg.Contracts,
	}, "one", "two")
	onDisk := func() int {
		found, err := filepath.Glob(filepath.Join(s.cfg.DataDir, "layers", "sha256:*"))
		if err != nil {
			t.Error(err)
		}
		return len(found)
	}
	ran := false
	reg.OnBlob(func(d string) {
		if d != layers[1] {
			return
		}
		ran = true
		if err := s.GC(); err != nil {
			t.Error(err)
		}
		if n := onDisk(); n != 1 {
			t.Errorf("%d layers after GC during the download, want 1", n)
		}
	})
	if _, _, err := s.pull(context.Background(), Ref{reg.Addr() + "/desk/a", image}); err != nil || !ran {
		t.Fatalf("pull: %v, gc ran %v", err, ran)
	}
	if err := s.GC(); err != nil {
		t.Fatal(err)
	}
	if n := onDisk(); n != 0 {
		t.Fatalf("%d layers still held after the pull", n)
	}
}
