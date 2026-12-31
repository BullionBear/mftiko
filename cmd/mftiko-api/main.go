// Command mftiko-api is the API server. It writes declarations (sessions, accounts) to the control plane's store and serves
// the web console. It does not query SYM (E00-D004, E02-D002). Session logs are the exception to E10-D001: the process
// calls the STS agent at AgentRecord.log_addr (E14-D010). Several replicas
// may run side by side; none of them takes part in an election (E10-D006).
//
// Settings come in three kinds (E10-D023). -in is the deployment JSON that mftiko-store roles reads (E10-D012, E13-D012);
// "-" reads stdin. -config is the API JSON, a file, or "-" when -in is not stdin:
//
//	users[].name, users[].token_sha256   static tokens for programs, stored as SHA-256 (E10-D009, E10-D055, E26-D005)
//	public_url                            where browsers reach the console; needed with oauth (E26-D004)
//	oauth.google.client_id, oauth.discord.client_id   optional sign-in providers (E26-D004)
//	allow                                 strategy repository allowlist; "*" or host plus path prefix (E10-D122)
//	registry_creds                        Docker config.json; one file, one auth entry per host (E10-D123)
//	plain_http_hosts                      hosts that use http; empty uses https (E10-D124)
//	retention                             W5 retention, Go duration, default 168h (E10-D017)
//	unavailable_after                     store unavailable threshold, Go duration, default 15s (E10-D014)
//	listen                                listen address, default :8080 (E10-D029)
//	shutdown_timeout                      drain limit after SIGTERM, Go duration, default 10s (E10-D027)
//	td_replica_grace                      how long a replica stays after its last session, Go duration, default 10s; must be >= the TD agent's -linger (E21-D050, E21-D058)
//
// Account kinds are not in the JSON. Run copies them from the exchange registry into the API
// (E10-D034). The API package does not import exchange.
//
// A TD instance's public key is not in the JSON. The process reads /td/{inst}/pubkey from the store and
// does not keep a fallback (E21-D004, E21-D064). td_keys in -config fails startup.
// A zero or omitted duration takes the default. Secrets are environment variables, and the matching flag
// overrides, as for the controller: the account key ring ($MFTIKO_ACCOUNT_KEYS, -account-keys; E21-D020), the Postgres
// DSN ($MFTIKO_POSTGRES_DSN, -postgres-dsn) and, for a provider in oauth, its client secret ($MFTIKO_GOOGLE_CLIENT_SECRET,
// -google-client-secret; $MFTIKO_DISCORD_CLIENT_SECRET, -discord-client-secret). Account keys are
// v<version>:<standard base64 of 32 bytes>, comma-separated. The first key encrypts; the rest only decrypt.
// A missing or malformed ring fails startup and does not quote the key.
//
// Load validates all of that and does not dial Postgres or a registry (E10-D024, E10-D060). Run opens a Postgres pool
// and does not wait for the connection; readiness follows the control plane's store, which is in the same Postgres
// (E10-D048, E25-D002). A strategy catalog request dials the registry. Every replica's reconcile deletes
// terminal sessions past retention (W5, E10-D017, E10-D083). One Mirror watches the whole /mftiko/v1/
// keyspace (E10-D025).
//
// People sign in with a username and a password (E26-D001). Their accounts are in Postgres: the console creates the first
// one, and mftiko-user makes others and resets a forgotten password. Programs send a static token of users[] as a bearer.
// It should be at least 32 random bytes; the config stores only its SHA-256, so the API cannot check the length (E10-D055):
//
//	token=$(openssl rand -base64 32 | tr -d '\n'); printf '%s' "$token" | sha256sum
//
// Put the hex digest in users[].token_sha256. The program sends the token string itself.
//
// -log-token is a file holding the session-log bearer (E14-D026). It is read once at startup and trimmed.
// The file must contain at least 32 bytes and no whitespace or control bytes. Deployments use
// /etc/mftiko/api/log-token. Without the flag the process still starts; only the two log routes answer
// 503 logs_unavailable. Changing the token requires a restart.
//
// /healthz is 200 while the process is up. /readyz is 200 while the store is available and 503 otherwise, and during
// shutdown; the body lists every region, all with the state of the one store (E10-D026, E10-D027, E25-D002). SIGTERM and SIGINT mark readiness 503, stop accepting, wait for in-flight requests up to
// shutdown_timeout, and exit 0.
//
// -web is the console build directory (web/build), read from disk on each request, not embedded. The directory
// itself is opened once at startup: replacing it (make web) needs a restart (E10-D114). A path that is
// not under /api/ and does not name a file returns index.html. Without -web the process serves only the API
// (E10-D028). -tls-cert and -tls-key together serve HTTPS with HTTP/2; without them the listener is plaintext HTTP
// for development (E10-D029).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/rs/zerolog"

	"github.com/BullionBear/mftiko/exchange"
	"github.com/BullionBear/mftiko/exchange/all"
	"github.com/BullionBear/mftiko/internal/api"
	"github.com/BullionBear/mftiko/internal/platform/buildinfo"
	"github.com/BullionBear/mftiko/pkg/logger"
)

func main() {
	opt, version, err := parseArgs(os.Args[1:], os.Getenv)
	if err != nil {
		fmt.Fprintln(os.Stderr, "mftiko-api:", err)
		os.Exit(2)
	}
	if version {
		fmt.Println(buildinfo.String())
		return
	}
	log := logger.New("mftiko-api", buildinfo.Version, buildinfo.CommitHash)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, opt, os.Stdin, log); err != nil && !errors.Is(err, context.Canceled) {
		log.Error().Err(err).Msg("exit")
		os.Exit(1)
	}
}

type options struct {
	in, config, web, cert, key string
	accountKeys                string
	google, discord            string
	postgres, logToken         string
}

func parseArgs(args []string, getenv func(string) string) (options, bool, error) {
	if getenv == nil {
		getenv = func(string) string { return "" }
	}
	var opt options
	fs := flag.NewFlagSet("mftiko-api", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	version := fs.Bool("version", false, "print the release and exit")
	fs.StringVar(&opt.in, "in", "", "deployment JSON, the same file as mftiko-store roles; - for stdin")
	fs.StringVar(&opt.config, "config", "", "API JSON (tokens, allow, registry, oauth, retention, thresholds); - for stdin")
	fs.StringVar(&opt.web, "web", "", "console build directory, served from disk; empty serves the API only")
	fs.StringVar(&opt.cert, "tls-cert", "", "TLS certificate; with -tls-key, serve HTTPS and HTTP/2")
	fs.StringVar(&opt.key, "tls-key", "", "TLS private key; with -tls-cert, serve HTTPS and HTTP/2")
	fs.StringVar(&opt.accountKeys, "account-keys", getenv(api.EnvAccountKeys), "account credential keys, v<version>:<base64>, first encrypts (default $"+api.EnvAccountKeys+")")
	fs.StringVar(&opt.postgres, "postgres-dsn", getenv(api.EnvPostgresDSN), "Postgres DSN; a pool is opened at startup and not waited on (default $"+api.EnvPostgresDSN+")")
	fs.StringVar(&opt.google, "google-client-secret", getenv(api.EnvGoogleSecret), "OAuth client secret of oauth.google (default $"+api.EnvGoogleSecret+")")
	fs.StringVar(&opt.discord, "discord-client-secret", getenv(api.EnvDiscordSecret), "OAuth client secret of oauth.discord (default $"+api.EnvDiscordSecret+")")
	fs.StringVar(&opt.logToken, "log-token", "", "file holding the session-log bearer; empty disables the log routes")
	if err := fs.Parse(args); err != nil {
		return options{}, false, err
	}
	return opt, *version, nil
}

func run(ctx context.Context, opt options, stdin io.Reader, log zerolog.Logger) error {
	if opt.in == "" || opt.config == "" {
		return errors.New("-in and -config are required")
	}
	if opt.in == "-" && opt.config == "-" {
		return errors.New("only one of -in and -config can read stdin")
	}
	logToken, err := readLogToken(opt.logToken)
	if err != nil {
		return err
	}
	dep, err := openArg(opt.in, stdin)
	if err != nil {
		return err
	}
	defer dep.Close()
	conf, err := openArg(opt.config, stdin)
	if err != nil {
		return err
	}
	defer conf.Close()
	cfg, err := api.Load(dep, conf, api.Input{
		AccountKeys:  opt.accountKeys,
		PostgresDSN:  opt.postgres,
		WebDir:       opt.web,
		TLSCert:      opt.cert,
		TLSKey:       opt.key,
		Log:          log,
		LogToken:     logToken,
		OAuthSecrets: map[string]string{"google": opt.google, "discord": opt.discord},
	})
	if err != nil {
		return err
	}
	// Kinds are not configuration. The registry is the list GET /account-kinds serves, and the
	// check create and update apply (E10-D034). internal/api does not import exchange.
	cfg.Kinds = accountKinds(all.Registry())
	return api.Run(ctx, cfg)
}

// accountKinds copies the registry's account kinds into the API's view of them. Supported is derived
// from how many venues the kind trades (E06-D014).
func accountKinds(r *exchange.Registry) []api.Kind {
	names := r.AccountKinds()
	out := make([]api.Kind, 0, len(names))
	for _, name := range names {
		k, ok := r.AccountKind(name)
		if !ok {
			continue
		}
		types := make([]string, len(k.KeyTypes))
		for i, t := range k.KeyTypes {
			types[i] = string(t)
		}
		ex, _ := r.ExchangeOfKind(name)
		out = append(out, api.Kind{
			Name: k.Name, Label: k.Label,
			Trades: append([]string(nil), k.Trades...), KeyTypes: types, Passphrase: k.Passphrase,
			Exchange: ex,
		})
	}
	return out
}

// readLogToken reads the session-log bearer once (E14-D026). An empty path disables the log
// routes. The error does not include the file's contents.
func readLogToken(path string) (string, error) {
	if path == "" {
		return "", nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("-log-token: %w", err)
	}
	tok := strings.TrimSpace(string(b))
	if tok == "" {
		return "", errors.New("-log-token: empty")
	}
	if len(tok) < 32 {
		return "", errors.New("-log-token: shorter than 32 bytes")
	}
	for i := 0; i < len(tok); i++ {
		c := tok[i]
		if c <= ' ' || c >= 0x7f {
			return "", errors.New("-log-token: unsupported byte")
		}
	}
	return tok, nil
}

func openArg(path string, stdin io.Reader) (io.ReadCloser, error) {
	if path == "-" {
		return io.NopCloser(stdin), nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	return f, nil
}
