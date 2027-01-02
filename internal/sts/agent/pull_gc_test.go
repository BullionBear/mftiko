package agent

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/BullionBear/mftiko/internal/platform/artifact"
	"github.com/BullionBear/mftiko/internal/platform/artifact/artifacttest"
	"github.com/BullionBear/mftiko/sdk"
)

// strategyManifest is a config Pull accepts for a strategy on this host.
func strategyManifest() artifact.Manifest {
	return artifact.Manifest{
		Schema: artifact.Schema, Kind: artifact.KindStrategy, Name: "hello", Runtime: "go",
		OS: runtime.GOOS, Arch: runtime.GOARCH, Entrypoint: []string{"one"}, Contracts: sdk.Contracts(),
	}
}

// runPull is one strategy pull, on this goroutine.
func runPull(ctx context.Context, p *puller, image string) *pullJob {
	job := &pullJob{running: true}
	p.mu.Lock()
	p.jobs[image] = job
	p.mu.Unlock()
	p.run(artifact.Request{Repository: "hello", Digest: image}, ctx)
	return job
}

func assertLayers(t *testing.T, data string, want bool, layers ...string) {
	t.Helper()
	for _, l := range layers {
		_, err := os.Stat(filepath.Join(data, "layers", l))
		if got := err == nil; got != want {
			t.Errorf("layer %s on disk: %v, want %v (%v)", l, got, want, err)
		}
	}
}

// A reconcile's GC between two layer downloads keeps the layers the pull already has, whether it downloaded them or
// found them in the cache. Nothing is held afterwards (E09-D101).
func TestStrategyLayersHeldDuringDownload(t *testing.T) {
	for _, cached := range []bool{false, true} {
		name := "downloaded"
		if cached {
			name = "cached"
		}
		t.Run(name, func(t *testing.T) {
			reg, data := artifacttest.New(t), t.TempDir()
			client := openArtifact(t, reg, data)
			p := collectPlane(t, client, nil, data)
			image, layers := reg.PutLayers(t, "hello", "v1", strategyManifest(), "one", "two", "three")
			if cached {
				other, _ := reg.PutLayers(t, "hello", "v0", strategyManifest(), "one")
				req := artifact.Request{Repository: "hello", Digest: other, Kind: artifact.KindStrategy}
				if _, err := client.Pull(context.Background(), req); err != nil {
					t.Fatal(err)
				}
				assertLayers(t, data, true, layers[0])
			}
			rounds := 0
			reg.OnBlob(func(d string) {
				for i, l := range layers {
					if i > 0 && d == l {
						p.collect(nil)
						assertLayers(t, data, true, layers[:i]...)
						rounds++
					}
				}
			})
			job := runPull(context.Background(), p.pulls, image)
			if rounds != 2 {
				t.Fatalf("gc ran %d times during the download, want 2", rounds)
			}
			if !job.ready {
				t.Fatalf("not ready: fails %d reason %q perm %q", job.fails, job.streakReason, job.perm)
			}
			for _, f := range []string{"one", "two", "three"} {
				if _, err := os.Stat(filepath.Join(job.rootfs, f)); err != nil {
					t.Error(err)
				}
			}
			p.collect(nil)
			assertLayers(t, data, false, layers...)
		})
	}
}

// A pull that fails or is cancelled before its last layer lets go of the ones it has (E09-D101).
func TestStrategyLayersReleasedWhenPullEnds(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fails uint32
		end   func(cancel context.CancelFunc)
	}{
		{"failed", 1, func(context.CancelFunc) {}},
		{"cancelled", 0, func(cancel context.CancelFunc) { cancel() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg, data := artifacttest.New(t), t.TempDir()
			p := collectPlane(t, openArtifact(t, reg, data), nil, data)
			image, layers := reg.PutLayers(t, "hello", "v1", strategyManifest(), "one", "two", "three")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			reg.OnBlob(func(d string) {
				if d != layers[2] {
					return
				}
				p.collect(nil)
				assertLayers(t, data, true, layers[:2]...)
				tc.end(cancel)
				panic(http.ErrAbortHandler) // drops the connection
			})
			job := runPull(ctx, p.pulls, image)
			if job.ready || job.running || job.perm != "" || job.fails != tc.fails {
				t.Fatalf("job %+v, want %d temporary failures", job, tc.fails)
			}
			assertLayers(t, data, true, layers[:2]...)
			p.collect(nil)
			assertLayers(t, data, false, layers...)
		})
	}
}

// Two pulls share a layer. The one that ends first does not release it for the other (E09-D101).
func TestStrategySharedLayerHeldByBothPulls(t *testing.T) {
	reg, data := artifacttest.New(t), t.TempDir()
	p := collectPlane(t, openArtifact(t, reg, data), nil, data)
	slow, slowLayers := reg.PutLayers(t, "hello", "v1", strategyManifest(), "one", "slow")
	quick, quickLayers := reg.PutLayers(t, "hello", "v2", strategyManifest(), "one", "quick")
	if slowLayers[0] != quickLayers[0] {
		t.Fatal("the images do not share a layer")
	}
	ran := false
	reg.OnBlob(func(d string) {
		if d != slowLayers[1] {
			return
		}
		ran = true
		if job := runPull(context.Background(), p.pulls, quick); !job.ready {
			t.Errorf("quick pull: reason %q perm %q", job.streakReason, job.perm)
		}
		p.collect(nil) // no session wants quick: its rootfs, and with it the reference to the layer, goes
		assertRootfs(t, data, quick, false)
		assertLayers(t, data, false, quickLayers[1])
		assertLayers(t, data, true, slowLayers[0])
	})
	if job := runPull(context.Background(), p.pulls, slow); !job.ready || !ran {
		t.Fatalf("slow pull: ran %v reason %q perm %q", ran, job.streakReason, job.perm)
	}
	p.collect(nil)
	assertLayers(t, data, false, slowLayers...)
}
