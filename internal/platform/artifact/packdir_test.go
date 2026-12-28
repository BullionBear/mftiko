package artifact

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestPackWorkerDir(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	exe, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	write := func(name string, b []byte, perm os.FileMode) {
		p := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, b, perm); err != nil {
			t.Fatal(err)
		}
	}
	write("python/bin/python3.12", exe, 0o755)
	write("app/worker.py", []byte("print(1)\n"), 0o644)
	if err := os.Symlink("python3.12", filepath.Join(root, "python/bin/python3")); err != nil {
		t.Fatal(err)
	}
	w := WorkerDir{
		Root: root, Kind: KindMDConn, Name: "pymd", Runtime: "python",
		Entrypoint: []string{"python/bin/python3", "app/worker.py"}, Env: map[string]string{"PYTHONUNBUFFERED": "1"},
	}
	img, err := PackWorkerDir(w)
	if err != nil {
		t.Fatal(err)
	}
	if again, err := PackWorkerDir(w); err != nil || again.Digest != img.Digest {
		t.Fatalf("not reproducible: %s then %s, %v", img.Digest, again.Digest, err)
	}
	var m Manifest
	if err := json.Unmarshal(img.Config, &m); err != nil {
		t.Fatal(err)
	}
	want, _ := WorkerContracts(KindMDConn)
	if m.Kind != KindMDConn || m.Runtime != "python" || m.OS != "linux" || m.Arch == "" || !slices.Equal(m.Entrypoint, w.Entrypoint) || !slices.Equal(m.Contracts, want) {
		t.Fatalf("manifest %+v", m)
	}
	zr, err := gzip.NewReader(bytes.NewReader(img.Layer))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for tr := tar.NewReader(zr); ; {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, h.Name)
	}
	if !slices.Equal(names, []string{"app", "app/worker.py", "python", "python/bin", "python/bin/python3", "python/bin/python3.12"}) {
		t.Fatalf("members %v", names)
	}

	for name, tc := range map[string]struct {
		edit func(*WorkerDir)
		want string
	}{
		"a script":        {func(w *WorkerDir) { w.Entrypoint = []string{"app/worker.py"} }, "ELF"},
		"missing":         {func(w *WorkerDir) { w.Entrypoint = []string{"bin/none"} }, "entrypoint"},
		"absolute":        {func(w *WorkerDir) { w.Entrypoint = []string{self} }, "inside the rootfs"},
		"platform's env":  {func(w *WorkerDir) { w.Env = map[string]string{"MFTIKO_X": "1"} }, "MFTIKO_"},
		"strategy":        {func(w *WorkerDir) { w.Kind = KindStrategy }, "kind"},
		"without runtime": {func(w *WorkerDir) { w.Runtime = "" }, "runtime"},
	} {
		bad := w
		tc.edit(&bad)
		if _, err := PackWorkerDir(bad); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := os.Symlink("/usr/bin/python3", filepath.Join(root, "python/bin/host")); err != nil {
		t.Fatal(err)
	}
	if _, err := PackWorkerDir(w); err == nil || !strings.Contains(err.Error(), "python/bin/host") {
		t.Errorf("a symlink out of the tree: %v", err)
	}
	if err := os.Remove(filepath.Join(root, "python/bin/host")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(self, filepath.Join(root, "python/bin/out")); err != nil {
		t.Fatal(err)
	}
	bad := w
	bad.Entrypoint = []string{"python/bin/out"}
	if _, err := PackWorkerDir(bad); err == nil || !strings.Contains(err.Error(), "leaves the directory") {
		t.Errorf("an entrypoint out of the tree: %v", err)
	}
}
