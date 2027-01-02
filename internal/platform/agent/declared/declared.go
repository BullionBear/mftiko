// Package declared runs worker artifacts that a declaration names by digest: an MD source in a session spec and a
// TD implementation on an account (E24-D009, PROTOCOL §8). It pulls and unpacks outside reconcile, says what is
// ready, and collects what nobody names. The latest artifact of the built-in workers is package latest.
package declared

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/rs/zerolog"

	shimv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/shim/v1"
	"github.com/BullionBear/mftiko/internal/platform/agent"
	"github.com/BullionBear/mftiko/internal/platform/artifact"
)

// slots is how many pulls and unpacks run at once, as on STS (E09-D058).
const slots = 4

// ReasonPulling is the reason while a pull has not finished and nothing has failed yet.
const ReasonPulling = "artifact_pulling"

// backoff is the wait after a failure that may pass (E09-D058).
var backoff = agent.Backoff{Min: time.Second, Max: time.Minute}

// ErrNotReady is a Launch with no unpacked artifact.
var ErrNotReady = errors.New("declared: the artifact is not ready")

// Ref is one artifact. Repository includes the registry host (E10-D122).
type Ref struct{ Repository, Digest string }

// Config is one agent's store. DataDir is its own: latest collects everything under its data directory that it
// does not know.
type Config struct {
	Credentials    string // Docker config.json; empty is anonymous
	PlainHTTPHosts []string
	DataDir        string
	Kind           string
	Contracts      []string // the majors the manifest must list
	MaxBytes       int64    // artifact.DefaultMaxBytes when 0
	Limits         artifact.UnpackLimits
	Log            zerolog.Logger
	Now            func() time.Time
}

// Store holds the artifacts in use.
type Store struct {
	cfg    Config
	client *artifact.Client
	sem    chan struct{}

	mu     sync.Mutex
	base   context.Context // of the pulls; Background until Run
	wanted map[string]struct{}
	jobs   map[string]*job
}

type job struct {
	ready    bool
	rootfs   string
	manifest artifact.Manifest
	running  bool
	cancel   context.CancelFunc
	reason   string // of the last failure
	final    bool   // the failure is about the digest's content, which never changes
	reject   bool   // the failure does not pass by waiting: it is reported as permanent
	fails    uint32
	next     time.Time
}

// New opens the data directory. Nothing is dialled until a digest is wanted.
func New(cfg Config) (*Store, error) {
	if cfg.Kind == "" || len(cfg.Contracts) == 0 {
		return nil, errors.New("declared: kind and contracts are required")
	}
	for _, h := range cfg.PlainHTTPHosts {
		if err := artifact.CheckHost(h); err != nil {
			return nil, fmt.Errorf("declared: plain http host %q: %w", h, err)
		}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	client, err := artifact.Open(artifact.Registry{Credentials: cfg.Credentials, PlainHTTPHosts: cfg.PlainHTTPHosts}, cfg.DataDir)
	if err != nil {
		return nil, err
	}
	return &Store{
		cfg: cfg, client: client, sem: make(chan struct{}, slots), base: context.Background(),
		wanted: map[string]struct{}{}, jobs: map[string]*job{},
	}, nil
}

// Run ends the pulls in flight when ctx is done.
func (s *Store) Run(ctx context.Context) {
	s.mu.Lock()
	s.base = ctx
	s.mu.Unlock()
	<-ctx.Done()
}

// Want names every artifact in use. One that is new starts to pull; the pull of one that is gone is cancelled, and
// its failures are forgotten, so naming it again tries again at once.
func (s *Store) Want(refs []Ref) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.wanted = make(map[string]struct{}, len(refs))
	for _, r := range refs {
		s.wanted[r.Digest] = struct{}{}
		s.ensure(r)
	}
	for dig, j := range s.jobs {
		if _, ok := s.wanted[dig]; ok {
			continue
		}
		if j.running {
			j.cancel()
			continue
		}
		delete(s.jobs, dig)
	}
}

// ensure starts a pull when none is running, done, or waiting out a failure.
func (s *Store) ensure(r Ref) {
	j := s.jobs[r.Digest]
	if j == nil {
		j = &job{reason: ReasonPulling}
		s.jobs[r.Digest] = j
	}
	if j.ready {
		if _, err := os.Stat(j.rootfs); err == nil {
			return
		}
		j.ready, j.reason = false, ReasonPulling
	}
	if j.running || j.final || s.cfg.Now().Before(j.next) {
		return
	}
	ctx, cancel := context.WithCancel(s.base)
	j.running, j.cancel = true, cancel
	go s.run(ctx, cancel, r)
}

// Ready says whether r can be launched. When it cannot, reason says why, and permanent that waiting does not help.
func (s *Store) Ready(r Ref) (ok bool, reason string, permanent bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.jobs[r.Digest]
	if j == nil {
		return false, ReasonPulling, false
	}
	return j.ready, j.reason, !j.ready && j.reject
}

// Launch is the process of r: the manifest's entrypoint and env, then env (PROTOCOL §4.6).
func (s *Store) Launch(r Ref, env []string) (*shimv1.Launch, error) {
	s.mu.Lock()
	j := s.jobs[r.Digest]
	if j == nil || !j.ready {
		reason := ReasonPulling
		if j != nil {
			reason = j.reason
		}
		s.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrNotReady, reason)
	}
	m, root := j.manifest, j.rootfs
	s.mu.Unlock()
	return m.Launch(root, env)
}

// GC deletes unpacked artifacts nobody names, but not one a process still runs from or one being pulled.
func (s *Store) GC() error {
	running, err := artifact.RunningDigests(s.cfg.DataDir)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	keep := maps.Clone(s.wanted)
	for _, d := range running {
		keep[d] = struct{}{}
	}
	for d, j := range s.jobs {
		if j.running {
			keep[d] = struct{}{}
		}
	}
	return s.client.GC(slices.Sorted(maps.Keys(keep)))
}

func (s *Store) run(ctx context.Context, cancel context.CancelFunc, r Ref) {
	defer cancel()
	root, m, err := s.pull(ctx, r)
	s.finish(r, root, m, err)
}

func (s *Store) pull(ctx context.Context, r Ref) (string, artifact.Manifest, error) {
	select {
	case s.sem <- struct{}{}:
		defer func() { <-s.sem }()
	case <-ctx.Done():
		return "", artifact.Manifest{}, ctx.Err()
	}
	// Until UnpackImage records them, GC has no rootfs that names these layers. Hold them from before the
	// first download: GC can run between two layers (E09-D101).
	var release func()
	defer func() {
		if release != nil {
			release()
		}
	}()
	fetched, err := s.client.Pull(ctx, artifact.Request{
		Repository: r.Repository, Digest: r.Digest, Kind: s.cfg.Kind, Contracts: s.cfg.Contracts, MaxBytes: s.cfg.MaxBytes,
		OnLayers: func(digests []string) (err error) {
			release, err = s.client.HoldLayers(digests)
			return err
		},
	})
	if err != nil {
		return "", artifact.Manifest{}, err
	}
	if err := fetched.Manifest.CheckLaunchFields(); err != nil {
		return "", artifact.Manifest{}, &artifact.Error{Reason: artifact.ReasonBadManifest, Permanent: true, Err: err}
	}
	root, err := s.client.UnpackImageFrom(ctx, fetched.Digest, r.Repository, fetched.Layers, s.cfg.Limits)
	return root, fetched.Manifest, err
}

func (s *Store) finish(r Ref, root string, m artifact.Manifest, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.jobs[r.Digest]
	if j == nil {
		return
	}
	j.running, j.cancel = false, nil
	log := s.cfg.Log.With().Str("kind", s.cfg.Kind).Str("repository", r.Repository).Str("digest", r.Digest).Logger()
	switch {
	case err == nil:
		*j = job{ready: true, rootfs: root, manifest: m}
		log.Info().Str("rootfs", root).Msg("declared artifact ready")
	case errors.Is(err, context.Canceled):
		j.reason = ReasonPulling
	default:
		j.reason = artifact.ReasonOf(err)
		if j.reason == "" {
			j.reason = artifact.ReasonUnavailable
		}
		// A missing digest and a refused login are the registry's to fix: they are reported as permanent, so the
		// session ends with the reason, and tried again all the same.
		j.reject = artifact.Permanent(err)
		j.final = j.reject && j.reason != artifact.ReasonUnauthorized && j.reason != artifact.ReasonNotFound
		j.next = s.cfg.Now().Add(backoff.After(j.fails))
		j.fails++
		log.Warn().Err(err).Str("reason", j.reason).Bool("permanent", j.final).Msg("declared artifact not ready")
	}
}
