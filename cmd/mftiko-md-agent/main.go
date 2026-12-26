// Command mftiko-md-agent places feed demand on conn workers (E09-D001, E04-D003).
//
// It reads the worker from the feed's UniversalTicker, writes the placement before the conn
// worker is pushed (E01-D010), and sends topic.UniversalTicker. The worker derives the subscription.
// A running worker keeps the binary it was spawned with (P9). The agent does not talk to SYM.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/rs/zerolog"

	mdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/mdctl/v1"
	"github.com/BullionBear/mftiko/exchange/all"
	"github.com/BullionBear/mftiko/internal/md/agent"
	mdconn "github.com/BullionBear/mftiko/internal/md/conn"
	"github.com/BullionBear/mftiko/internal/platform/agent/declared"
	"github.com/BullionBear/mftiko/internal/platform/agent/latest"
	"github.com/BullionBear/mftiko/internal/platform/artifact"
	"github.com/BullionBear/mftiko/internal/platform/buildinfo"
	"github.com/BullionBear/mftiko/internal/platform/natsdev"
	"github.com/BullionBear/mftiko/internal/platform/sealbox"
	"github.com/BullionBear/mftiko/internal/platform/state"
	"github.com/BullionBear/mftiko/pkg/logger"
)

func main() {
	version := flag.Bool("version", false, "print the release and exit")
	instance := flag.String("instance", "", "MD instance name")
	topology := flag.String("topology", "", "deployment topology JSON")
	password := flag.String("etcd-password", os.Getenv("MFTIKO_ETCD_PASSWORD"), "etcd password (default $MFTIKO_ETCD_PASSWORD)")
	workDir := flag.String("work-dir", "", "sockets, exit files, and worker logs")
	shim := flag.String("shim", "", "mftiko-shim executable")
	conn := flag.String("conn", "", "mftiko-md-conn executable, for development; production uses -registry")
	var art latest.Flags
	art.Register(flag.CommandLine, latest.RepoMDConn)
	natsURL := flag.String("nats", envOr("NATS_URL", "nats://127.0.0.1:4222"), "NATS URL (default $NATS_URL or the dev server)")
	creds := flag.String("nats-creds", os.Getenv("MFTIKO_NATS_CREDS"), "NATS user credentials file (default $MFTIKO_NATS_CREDS)")
	endpoints := flag.String("endpoints", "", "JSON object of venue to websocket URL override")
	restEndpoints := flag.String("rest-endpoints", "", "JSON object of venue to REST URL override for the conn worker's depth snapshot")
	natsAccount := flag.String("nats-account", "", "the MFTIKO account's public key; required with -source-signing-key")
	plainHosts := flag.String("plain-http-hosts", "", "comma-separated registry hosts of declared sources that are reached over plain HTTP")
	sourceKey := flag.String("source-signing-key", "", "seed file of this instance's source signing key, which signs the NATS user of each declared source (E24-D005); empty runs only the built-in worker")
	sealKey := flag.String("seal-key", "", "this instance's private key for the credentials of declared sources (0600, mftiko-seal keygen); empty runs only sources that name no account")
	linger := flag.Duration("linger", agent.DefaultLinger, "how long an atom with no owners stays subscribed")
	logRetainDays := flag.Int("log-retain-days", 7, "days to keep logs of worker keys that no longer appear")
	flag.Parse()
	if *version {
		fmt.Println(buildinfo.String())
		return
	}
	log := logger.New("mftiko-md-agent", buildinfo.Version, buildinfo.CommitHash)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	worker, err := art.Launcher(artifact.KindMDConn, "conn", *conn, log)
	if err != nil {
		log.Error().Err(err).Msg("exit")
		os.Exit(1)
	}
	if err := run(ctx, *instance, *topology, *password, *workDir, *shim, worker, *natsURL, *creds, *endpoints, *restEndpoints, *linger, *logRetainDays, sourceFlags{account: *natsAccount, key: *sourceKey, plainHosts: *plainHosts, sealKey: *sealKey, art: art}, log); err != nil && !errors.Is(err, context.Canceled) {
		log.Error().Err(err).Msg("exit")
		os.Exit(1)
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func run(ctx context.Context, instance, topology, password, workDir, shimPath string, worker latest.Launcher, natsURL, creds, endpoints, restEndpoints string, linger time.Duration, logRetainDays int, src sourceFlags, log zerolog.Logger) error {
	retain, err := retainFor(logRetainDays)
	if err != nil {
		return err
	}
	switch {
	case instance == "" || topology == "" || password == "" || workDir == "" || shimPath == "":
		return errors.New("instance, topology, etcd password, work dir, and shim are required")
	case natsURL == "" || creds == "":
		return errors.New("nats URL and creds are required")
	}
	topo, err := readTopology(topology)
	if err != nil {
		return err
	}
	workDir, err = cleanAbs(workDir)
	if err != nil {
		return err
	}
	shimPath, err = cleanAbs(shimPath)
	if err != nil {
		return err
	}
	overrides, err := readOverrides(endpoints)
	if err != nil {
		return err
	}
	workerEnv := []string{"MFTIKO_NATS_URL=" + natsURL, "MFTIKO_NATS_CREDS=" + creds}
	if restEndpoints != "" {
		rest, err := readOverrides(restEndpoints)
		if err != nil {
			return err
		}
		v, err := mdconn.EncodeRESTOverrides(rest)
		if err != nil {
			return err
		}
		workerEnv = append(workerEnv, mdconn.EnvRESTOverrides+"="+v)
	}
	sourceCreds, err := src.creds()
	if err != nil {
		return err
	}
	sources, err := src.store(log)
	if err != nil {
		return err
	}
	unseal, pub, err := src.unsealer()
	if err != nil {
		return err
	}
	reg := all.Registry()
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "md-agent"
	}
	return agent.Run(ctx, agent.Config{
		Topology: topo, Instance: instance, Dial: state.AuthDial(instance, password),
		Term:    state.TermOptions{ID: fmt.Sprintf("%s:%d", host, os.Getpid())},
		WorkDir: workDir, Shim: shimPath, Worker: worker,
		WorkerEnv: workerEnv,
		Markets:   agent.MarketsFrom(reg), Overrides: overrides,
		SourceEnv: []string{"MFTIKO_NATS_URL=" + natsURL}, SourceCreds: sourceCreds, Sources: sources,
		Unseal: unseal, Pubkey: pub,
		Linger: linger, LogRetain: retain, Release: buildinfo.Version, Log: log,
	})
}

// sourceFlags are what declared sources need besides the built-in worker's settings (E24-D002).
type sourceFlags struct {
	account, key, plainHosts, sealKey string
	art                               latest.Flags
}

// store is where declared sources are pulled to, or nil when the instance has no signing key. It has a directory of
// its own under -data: package latest collects what it does not know in its own.
func (f sourceFlags) store(log zerolog.Logger) (agent.Sources, error) {
	if f.key == "" {
		return nil, nil
	}
	if f.art.DataDir == "" {
		return nil, errors.New("-data is required with -source-signing-key")
	}
	dir, err := cleanAbs(filepath.Join(f.art.DataDir, "declared"))
	if err != nil {
		return nil, err
	}
	var hosts []string
	for _, h := range strings.Split(f.plainHosts, ",") {
		if h = strings.TrimSpace(h); h != "" {
			hosts = append(hosts, h)
		}
	}
	contracts, _ := artifact.WorkerContracts(artifact.KindMDConn)
	st, err := declared.New(declared.Config{
		Credentials: f.art.Credentials, PlainHTTPHosts: hosts, DataDir: dir, Kind: artifact.KindMDConn,
		Contracts: contracts, MaxBytes: f.art.MaxBytes, Log: log,
	})
	if err != nil {
		return nil, err
	}
	return agent.DeclaredSources(st), nil
}

// creds signs one NATS user per spawn of a declared source, or is nil when the instance has no key for it.
func (f sourceFlags) creds() (agent.SourceCreds, error) {
	if f.key == "" {
		return nil, nil
	}
	signer, err := natsdev.LoadSourceSigner(f.account, f.key)
	if err != nil {
		return nil, err
	}
	return func(id string) (*mdctlv1.NatsCredentials, error) {
		token, seed, inbox, err := signer.Source(id)
		if err != nil {
			return nil, err
		}
		return &mdctlv1.NatsCredentials{UserJwt: token, Seed: seed, InboxPrefix: inbox}, nil
	}, nil
}

// unsealer opens the credentials of the accounts that declared sources name (E24-D006), or is nil without a seal key.
func (f sourceFlags) unsealer() (agent.Unsealer, sealbox.PublicKey, error) {
	if f.sealKey == "" {
		return nil, sealbox.PublicKey{}, nil
	}
	if f.key == "" {
		return nil, sealbox.PublicKey{}, errors.New("-seal-key is for declared sources: it needs -source-signing-key")
	}
	key, err := sealbox.LoadKeyFile(f.sealKey)
	if err != nil {
		return nil, sealbox.PublicKey{}, err
	}
	return func(sealed []byte, id int64, kind string) (sealbox.Credentials, error) {
		return sealbox.OpenCredentials(key, sealed, id, kind)
	}, key.Public(), nil
}

// retainFor converts -log-retain-days. Fewer than 1 day, and a duration that does not fit, are rejected (E12-D041).
func retainFor(days int) (time.Duration, error) {
	if days < 1 {
		return 0, errors.New("log retain days must be at least 1")
	}
	const day = 24 * time.Hour
	if time.Duration(days) > (1<<63-1)/day {
		return 0, errors.New("log retain days out of range")
	}
	return time.Duration(days) * day, nil
}

func readTopology(path string) (state.Topology, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return state.Topology{}, err
	}
	var topo state.Topology
	if err := json.Unmarshal(b, &topo); err != nil {
		return state.Topology{}, fmt.Errorf("topology: %w", err)
	}
	if err := topo.Validate(); err != nil {
		return state.Topology{}, err
	}
	return topo, nil
}

func readOverrides(path string) (map[string]string, error) {
	if path == "" {
		return nil, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var out map[string]string
	if err := json.Unmarshal(b, &out); err != nil {
		return nil, fmt.Errorf("endpoints: %w", err)
	}
	return out, nil
}

func cleanAbs(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	return filepath.Clean(abs), nil
}
