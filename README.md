# mftiko

Go trading framework with three independent process-control planes — strategy (STS), market data (MD) and execution (TD) — each run by its own agent. Workers sit behind a shim so an agent can rotate without stopping them. Control state lives in one Postgres, as a versioned key-value store every process connects to; data moves over NATS.

Design: [docs/DECISIONS.md](docs/DECISIONS.md). Protocols and contracts: [docs/PROTOCOL.md](docs/PROTOCOL.md).

> Status: active development. All three control planes (STS, MD, TD), the Go strategy SDK with conformance suite, controller, symbol service, and exchange adapters (Binance, OKX, Bybit) are implemented with testnet acceptance tests.

## Layout

Three blocks plus the exchange package (DECISIONS E00-D006); `internal/archtest` checks the dependency rules between them.

```
internal/                 ① the planes, private
  api/                    API server: declarations into the control plane's store, serves the web console
  platform/               trading-agnostic runtime: agent skeleton, shim, kv (the control plane's store in Postgres), state (its keys, terms and mirrors), natsx, artifact, sealbox, bearer (token files), logger, buildinfo
  sts/                    strategy plane; conformance/ (SDK conformance suite)
  md/                     market-data plane; conn/ (conn worker), fetch/ (md.fetch)
  td/                     execution plane; account/ (account worker), history/ (PostgreSQL)
  sym/                    symbol service: one logic layer, served over NATS (symnats/, the internal planes) and gRPC (symgrpc/, contract S for outside clients)
  controller/             controller: pure decisions, daemon/ campaigns and writes
sdk/                      ② Go strategy SDK, the reference implementation of PROTOCOL §9; depends on contract only
sdk/md/                   ② Go library for MD workers (PROTOCOL §13); optional, and not linked by the strategy SDK
contract/                 ③ what both ends compile against; source of truth is docs/PROTOCOL.md
  proto/mftiko/<pkg>/v1/  protobuf contracts
  gen/                    generated Go (make proto, make openapi; committed, do not edit)
  openapi/api/v1.yaml     contract A, the API server's OpenAPI document (make openapi)
  wire/                   encodings protobuf cannot express: frame (C3, C4), envelope (md.f), cloid (client_order_id); c4, the worker side of C4
  symbol/                 UniversalTicker, venue registry, the Resolver interface
exchange/                 exchange adapters: interfaces by plane, one package per exchange (binance, okx, bybit)
  transport/              the workers' network: proxy, TLS and DNS shared by fasthttp/ (REST Doer) and ws/ (websocket conn)
cmd/                      one directory per binary (bin/<name> after `make build`); the only place that wires them together
  mftiko-api              API server
  mftiko-sts-agent        strategy-plane agent
  mftiko-md-agent         market-data-plane agent
  mftiko-td-agent         execution-plane agent (also backfill and history drain)
  mftiko-shim             per-worker shim
  mftiko-md-conn          MD conn worker: one websocket per (venue, route, n)
  mftiko-td-account       TD account worker: one per api_id (connections, recon, account state)
  mftiko-mdfetch          stateless md.fetch service
  mftiko-sym              symbol service: NATS always; SymService over gRPC with -grpc-addr and a bearer token file (docs/operations.md, "SYM 的 gRPC")
  mftiko-migrate          applies the PostgreSQL migrations (a deploy step)
  mftiko-store            the control plane store: its roles, its state, an import from etcd, and what a restore needs
  mftiko-user             the people who sign in: add one, reset a password, delete
  mftiko-pack             packs a strategy binary into an OCI artifact and pushes it
  mftiko-controller       controller: one leader, derives demands
  mftiko-nats-dev         generates dev NATS operator, accounts and user creds, and checks them
  mftiko-webhook-dev      the dev Alertmanager's webhook receiver, which writes each alert to a file
  mftiko-alert-smoke      checks the dev strategy log alerts end to end (make dev-alert-smoke)
  mftiko-seal             makes a TD instance's key pair and seals account credentials to it
  mftiko-conformance      conformance suites for a strategy SDK, an MD worker and a TD worker (PROTOCOL §9.8, §13.9, §14.10)
  mftiko-eventlog         dumps a Go strategy's event log as JSON lines, offline (PROTOCOL §12)
  mftiko-latency-exporter  Prometheus latency metrics from session event logs (E17-D001–E17-D006)
  mftiko-md-accept        drives the MD feed-path acceptance (deploy/accept)
  mftiko-td-accept        drives the TD trading-path acceptance (deploy/accept)
  mftiko-api-accept       drives the end-to-end acceptance through mftiko-api (deploy/accept)
examples/strategies/      hello, tape-keeper; import only sdk and contract, as an outside author would
examples/md/              MD workers written to PROTOCOL §13: go, python (no mftiko library), and binance-sbe, a Go module of its own
examples/td/paper/        a TD worker written to PROTOCOL §14 with only contract; its exchange is simulated in the process
migrations/               PostgreSQL schema: NNNN_name.up.sql / .down.sql, embedded into mftiko-migrate
deploy/dev/               local development services (PostgreSQL, NATS, registry), SYM with gRPC on 127.0.0.1:7450, mftiko-api serving the console, the controller and sts1; Alloy, Loki, Prometheus and Alertmanager for alerts; Prometheus also scrapes mftiko-latency-exporter (E17-D006)
deploy/open/              end-to-end test: sessions on declared MD and TD workers, with every server a process of its own
deploy/accept/            MD, TD and end-to-end acceptance against a venue's testnet: compose stack, accept.sh, runbook
web/                      SvelteKit console (single-page app served by mftiko-api); e2e/ is the Playwright smoke
docs/                     DECISIONS.md, PROTOCOL.md, runbook.md (alerts and operations), operations.md (reference), release.md, cli.md
```

## Make

| target | does |
|---|---|
| `make` | `proto`, `openapi`, `build`, `examples`, `web` |
| `make tools` | `go install`s protoc-gen-go, buf, oapi-codegen and oasdiff into `bin/tools`, versions pinned (E10-D043, E10-D044) |
| `make proto` | regenerates `contract/gen/mftiko` from `contract/proto/`; commit the result with the `.proto` change |
| `make openapi` | Redocly lint, then regenerates `contract/gen/api/v1` and `web/src/lib/gen/api/v1.ts` (E10-D047) |
| `make proto-lint` / `make proto-breaking` | buf lint / buf breaking against `main` (`BUF_AGAINST=` another buf input); drafts listed in `buf.yaml` are exempt (DECISIONS E00-D007) |
| `make openapi-lint` / `make openapi-breaking` | Redocly lint / `oasdiff breaking` against `main` (`OAS_BASE=` another commit); a breaking change fails the build (E10-D116) |
| `make gen-check` | fails if `contract/gen/`, `web/src/lib/gen/`, `go.mod` or `go.sum` are not what `make proto` and `make openapi` produce |
| `make build` | every command into `bin/` |
| `make cli-dist` | CLI release tarballs and `SHA256SUMS` in `bin/dist/` (E11-D035) |
| `make server-dist` | host server tarball and `SHA256SUMS` in `bin/dist/`; needs `web/build` from `make web` (E12-D026) |
| `make examples` | example strategies into `bin/examples/` |
| `make test` / `make test-race` / `make vet` | Go tests / with the race detector, uncached / vet |
| `make check` | `proto-lint`, `proto-breaking`, `openapi-lint`, `openapi-breaking`, `gen-check`, `vet`, `build`, `cli-dist`, `test-race`, `sdk-conformance`, `web-check`, `web`, `server-dist` (CI runs these from `.github/workflows/ci.yml`) |
| `make web` / `make web-dev` / `make web-check` | build, dev server, svelte-check |
| `make dev-up` / `make dev-down` | generate dev NATS credentials and API config (`deploy/dev/data/api`, the CLI's token in `token`), build Linux binaries (`mftiko-api`, `mftiko-controller`, `mftiko-sts-agent`, `mftiko-shim`, `mftiko-webhook-dev`, `mftiko-latency-exporter`, `mftiko-sym`, and the example strategies in `bin/linux/examples/`) and the console, then start / stop a local PostgreSQL (with the migrations and the control plane's roles applied), NATS, registry, SYM (refreshing `DEV_SYM_FEEDS`, default `BinanceUM/Perp`; gRPC on `127.0.0.1:7450`, token in `deploy/dev/data/sym/token`), the API with the console on `127.0.0.1:8080` (it asks you to make a user the first time), the controller and the STS agent `sts1` (Docker); `dev-up` waits until all are healthy. Sessions with no feeds and no accounts run; `md1` and `td1` are not started (docs/operations.md, "dev"). Alongside: Alloy sends sts1's strategy stderr to Loki (`127.0.0.1:3100`), Prometheus (`127.0.0.1:9090`) scrapes the API and `mftiko-latency-exporter` (no latency alerts; E17-D006), and both the API rules and Loki send alerts to one Alertmanager (`127.0.0.1:9093`), which writes each one to `deploy/dev/data/webhook/received.jsonl` (E16-03; docs/operations.md, "策略 log 與告警") |
| `make accept-up` / `make accept-down` | start / stop the acceptance stack; the checks themselves, including the end-to-end ones (`accept.sh e2e-up`, `e2e-all`, `console-smoke`) and the SYM gRPC smoke (`accept.sh sym-grpc`), are in `deploy/accept/README.md` |
| `make dev-nats-smoke` | run the dev NATS permission checks (`deploy/dev/nats-smoke.sh`) against the compose server |
| `make dev-alert-smoke` | after `make dev-up`, check the strategy log alerts end to end (`deploy/dev/alert-smoke.sh`): R1, R2 and R5 once each and `MftikoAgentDown` once reach the webhook receiver, and the three are inhibited while sts1 is stopped (E16-04; docs/operations.md, "策略 log 與告警"). It stops sts1 for about a minute, so it refuses while sts1 runs a session |
| `make migrate-up` / `make migrate-status` | apply pending migrations / list them against `$DATABASE_URL` |
| `make migrate-new NAME=...` | creates the next `NNNN_<name>.up.sql` / `.down.sql` pair |
| `make clean` | removes `bin/` and web build output |
| `make help` | lists targets |

Building and testing the Go code need only Go 1.26+: the generated code is committed. `make openapi`, `make web`, `make check` and `make dev-up` also need Node 22+ and npm; `make proto` needs only the Go tools from `make tools`. Docker only for `make dev-up` and `deploy/accept`. No other tools need to be installed by hand. `DATABASE_URL` defaults to the local PostgreSQL from `deploy/dev/compose.yaml`. Its NATS is at `nats://127.0.0.1:4222`, one server, core NATS only, no TLS. The generated server config sets `max_control_line` to 262144 (E08-D027): a session JWT lists each feed, and the server default of 4096 rejects that CONNECT line. `make dev-up` generates the operator, account and user credentials into `deploy/dev/data/nats`, which is gitignored. MD and md.fetch use those creds. The dev compose registry is `registry:2` at `127.0.0.1:5000`, with no authentication (E09-D010).

## CLI

`mftiko` is the command-line client for the API. Each `v*` tag's GitHub Release has binaries for darwin/arm64, darwin/amd64, linux/amd64 and linux/arm64. You can also run `go install github.com/BullionBear/mftiko/cmd/mftiko@<tag>`, or `make build`. [docs/cli.md](docs/cli.md) covers installation, the config file and tokens, a first session with `hello`, and the exit codes. `mftiko version` prints the CLI release and the `api.v1` version it was built against.

The same Release carries `mftiko-server_<tag>_linux_amd64.tar.gz`: the host binaries, the console, and `bin/mftiko-release`, which installs and switches versions on a deploy machine. [docs/release.md](docs/release.md) covers the tarball, the switch order and the checksum.

## Packing a strategy

`mftiko-pack` packs a binary that is already built and pushes the image (E09-D002, E09-D036).

```
make examples
make build
bin/mftiko-pack -bin bin/examples/hello -name hello -repo 127.0.0.1:5000/hello -plain-http
```

`make dev-up` starts the registry. The line printed on success is the image manifest digest, which is `StrategyRef.code`. `-tag` is optional and only names the image for a person to look up; the same binary and parameters pack to the same digest either way (E09-D038). A registry that asks for a login is read from `~/.docker/config.json` (E09-D040). `-plain-http` is for the dev registry.

## Packing a data artifact

`mftiko-pack data` packs a directory, for example a pretrained model, into a data artifact that a session reads read-only under `$MFTIKO_INPUT_DIR/<name>/` (PROTOCOL §8.4, E15-D001).

```
bin/mftiko-pack data -dir ./model -repo 127.0.0.1:5000/data/model -tag v1 -plain-http
```

stdout is the manifest digest; a session file names it under `inputs` with the repository, which must be in the API's `allow` (E15-D007):

```yaml
inputs:
  - name: model                        # $MFTIKO_INPUT_DIR/model/
    repository: registry:5000/data/model
    digest: sha256:…
```

With `make dev-up`, push to `127.0.0.1:5000` from the host and write `registry:5000`, the name the API and STS use, in the session file; the digest is the same. A summary of the entries and sizes goes to stderr. The same directory packs to the same digest, with or without `-tag`, and blobs the registry already has are not sent again (E15-D008). Credentials and `-plain-http` work as for a strategy.

Nothing is pushed when the directory has an entry the STS would refuse to unpack: an absolute symlink, a symlink whose target contains `..`, a socket, a device, a fifo, or a name starting with `.wh.` (E15-D004). `-L` packs what each symlink points at instead, which a HuggingFace cache needs. Nothing is pushed over the limits either: `-max-unpacked-bytes` and `-max-unpacked-files` (defaults 4 GiB and 100,000 entries, counting directories) and `-max-bytes` (default 1 GiB) for the compressed upload. The unpacked flags must be raised together with the STS flags of the same name, or a tree over 4 GiB is not pushed (E15-D015). `-max-bytes` must match the STS `-max-artifact-bytes` (E15-D005). Model weights barely compress, so the 1 GiB is the limit that binds. The API's `max_input_bytes` checks that compressed size when the session is created. It does not download the layer or check the unpacked size (E15-D016). The whole procedure, credentials and failures are in [docs/operations.md](docs/operations.md#上傳資料-artifact).

## API authentication

**People sign in with a username and a password** (E26-D001). Open the console: while there is no user yet it asks you to choose both, and signs you in. Users are in Postgres. The CLI signs in the same way, with `mftiko login`. A sign-in lasts 30 days, until you log out, or until the password changes. The console's Settings page (click your name) changes the password.

The first person to open a new deployment's console gets that first user, so do it right away, or make it on the host before the API is reachable. The same command resets a forgotten password and adds more people:

```sh
mftiko-user -database "$DATABASE_URL" set yite   # asks for the password twice; also: list, delete NAME
```

**Google and Discord are optional** (E26-D004). Register an OAuth client with the provider, with the redirect URI `<public_url>/api/v1/auth/oauth/google/callback` (or `discord`), then set in the API JSON:

```json
"public_url": "https://mftiko.example.com",
"oauth": {"google": {"client_id": "…"}, "discord": {"client_id": "…"}}
```

and the client secrets in `MFTIKO_GOOGLE_CLIENT_SECRET` and `MFTIKO_DISCORD_CLIENT_SECRET`. After a restart, link your account under Settings; from then on the login page's button signs you in. An account nobody linked cannot sign in, whatever its email. `public_url` is https, or http on localhost. Details are in [docs/operations.md](docs/operations.md#登入與使用者).

**Programs use a token** (E26-D008), such as a PMS or a CI job. Make one in the console under Settings, "Access tokens": give it the program's name, and copy it, because it is shown once. The program sends `Authorization: Bearer <token>`. It works at once, does what you can do, except look after your password and tokens, and has no end until you revoke it on the same page. A new password does not revoke it.

A token can also be in the API JSON (E26-D005), for a deployment where nobody has signed in yet, or a program that has to go on while Postgres is away. The API JSON stores `users[].name` and `users[].token_sha256`, the hex SHA-256 of the token, and never the token itself (E10-D055). The API cannot check the length, so generate at least 32 random bytes and keep the token somewhere the config file does not:

```sh
token=$(openssl rand -base64 32 | tr -d '\n')
printf '%s' "$token" | sha256sum
```

**The console's Audit page says who did what** (E26-D009): when, which user, with the console, the CLI or which token, the operation and its result, refused ones too. Reads are in the `audit` table and not on the page.

The console's cookie is `mftiko_session`: `HttpOnly`, `Secure`, `SameSite=Strict`. `Secure` is set on plaintext HTTP as well (E10-D050), so away from localhost the console needs HTTPS. Password checks run one at a time, and a wrong one holds the next back for a second (E26-D003); nobody is locked out.

The account credential keys (`MFTIKO_ACCOUNT_KEYS` or `-account-keys`) are shared by every replica (E21-D020): `v<version>:<standard base64 of 32 bytes>`, comma-separated, first key encrypts, the rest only decrypt. A missing or malformed ring stops the process at startup and does not print the key. Every replica rewrites `credentials` rows whose `key_version` is not the current key (E21-D032). `mftiko_account_key_old` counts the rows still on another version; the sample is omitted when the count cannot be read, and a missing sample is not zero. Rotation steps are in `docs/runbook.md`. The Postgres DSN (`MFTIKO_POSTGRES_DSN` or `-postgres-dsn`) is the database of the accounts, the session records, the audit and the control plane's store (E25-D001). The process opens a pool at startup and does not wait for it to connect; `/readyz` is 503 while the store cannot be reached (E10-D048, E25-D002). `GET /metrics` is Prometheus text for this process's own gauges (E12-D038). Apply `migrations/0003_audit` before expecting audit rows. Account create, read, update, and delete use migrations `0008_accounts` and `0009_account_projection`. The store keeps a projection of each live account on its `td_instance` (E21-D022). A failed audit write does not change the HTTP response.

## Tests

The tests of `internal/platform/natsx` start an embedded core NATS server (`natsxtest`, nats-server v2.15.0, the same release as the dev image). They do not use the compose service and need no extra binary. The tests of `internal/platform/natsdev` start an embedded server with the same operator, account and full-resolver config `make dev-up` writes, and generated credentials in a temporary directory.

Every test that needs PostgreSQL runs a real one of its own (`pgtest`, and `kvtest` for the control plane's store). They find the server through `MFTIKO_PG_BIN` (the `postgres` binary; `initdb` is the one beside it), else `postgres` on `PATH`, and are skipped when there is neither. Set `MFTIKO_REQUIRE_PG=1` to make a missing binary a failure instead; CI does, so a run that skipped them cannot pass.

CI (`.github/workflows/ci.yml`) runs on every pull request and on `main`. `lint` runs buf, OpenAPI, `gen-check`, and `vet`. `build` runs `build`, the CLI and server release tarballs, the web console, worker packing into `registry:2`, and Go SDK conformance. `test` is a matrix read from `.github/test-shards.txt`: each named line is one or more packages, and the `rest` line is every other package, so a new package is tested without a workflow edit. Those jobs run `make test-race` (`-race -count=1`). PostgreSQL is installed from the runner image's packages, only for `test`. `buf breaking` and `oasdiff breaking` compare with the pull request's base. `systemd` is the adoption run. `ci-ok` passes only when `lint`, `build`, `test-shards`, `test`, and `systemd` do.

`internal/sts/conformance` is the SDK conformance harness (PROTOCOL §9.8, E08-D028–E08-D039). `go test -race` runs it against `fakeworker`: one compliant pass, and one deliberate failure for each check (E08-D034). Those tests poll observable conditions. Every pull request also runs the full Go SDK suite: `make sdk-conformance` builds `examples/strategies/conform` and runs it through `mftiko-conformance` (E08-D064). Try a worker locally with `mftiko-conformance -- <worker argv>`.

## Logging and build identity

Every platform binary and the Go SDK log through `pkg/logger` (zerolog): JSON, one object per line, on stderr. Each line carries `component`, `version` and `commit`. A strategy uses `ctx.Log()` inside a hook and `sdk.Log()` outside one. Its `component` is `strategy`; `version` and `commit` come from that strategy binary, and `ctx.Log()` also carries `session_id`. Stdout stays the strategy's own data.

- `MFTIKO_LOG_LEVEL`: `trace`, `debug`, `info` (default), `warn`, `error`.
- `MFTIKO_LOG_FORMAT=console`: human-readable output for local development.

The STS agent passes both variables to the session worker when they are set on the agent (E15-D021). `make build` stamps `internal/platform/buildinfo` with the version (`git describe`, matching `vX.Y.Z` tags), the short commit hash and the UTC build time. Every binary prints them with `-version`. Platform processes pass that identity into the logger. A strategy does not: its log fields come from its own build info.

## Other languages

The platform ships only the Go SDK. A strategy in another language works if its SDK follows PROTOCOL §9 and passes `mftiko-conformance` (DECISIONS E08-D002). The Go standard strategy is `examples/strategies/conform`, and CI runs that binary through the harness on every pull request (E08-D064). Claiming a contract in a manifest after the suite passes is a release rule; the STS agent does not read the report at spawn (E08-D032).
