// Package api is the API server: declarative start and end of sessions, accounts, the strategy catalog, and the
// read side for the web console and the CLI (E10-D001).
//
// The contract is the OpenAPI document contract/openapi/api/v1.yaml (E10-D002), not the platform's protos: requests are
// converted to session.v1 SessionSpec and state.v1 Account here, and nothing outside this package sees those types.
// Writes to the control plane's store are guarded by create-only and mod_revision conditions instead of an
// election (PROTOCOL §3.2 W10, E10-D006). They go through state.APIWriter, whose scope lets the API put specs and accounts
// and delete statuses, never put them (E10-D042). A lost condition is 409 conflict; a store not reached is 503
// region_unavailable. session_id is drawn at random and checked against the mirror, which must be
// available, then created create-only (E10-D007, E10-D042).
// api_id is drawn at random and is unique by the Postgres primary key, with no mirror scan (E10-D008, E21-D002, E21-D030).
// Account rows are the authority. The account key in the store is a projection written after the Postgres commit (E21-D022).
// Account reads come from Postgres (E21-D029). Session and instance reads are answered
// from one Mirror of the whole keyspace (E10-D014, E10-D025). Session and instance reads, session records, and SSE are E10-D092–E10-D097.
// SSE reads that Mirror too: Last-Event-ID is a revision, and a client that resumes gets the current state and the
// sessions deleted since (E25-D010).
// Every /api request is authenticated, except what somebody needs in order to sign in: auth/methods, auth/setup,
// auth/login and auth/oauth (E26-D001–E26-D004). People have accounts in Postgres (package users) and get a session,
// whose token is the console's cookie and the CLI's bearer; programs send a static token of the config (E26-D005).
// Cookie writes and public ones need Content-Type: application/json; bearer writes do not (E10-D110). On reply the audit row is queued and written to Postgres; /healthz, /readyz, and /metrics are not
// (E10-D010, E10-D049, E12-D038). GET /api/v1/sessions/{id}/logs and .../logs/export call the STS
// agent when a log token is set (E14-D010, E14-D025–E14-D030). With no token those two routes answer
// 503 logs_unavailable; the rest of the API, including /readyz, is unchanged. The strategy catalog is served from the registry (E10-D056–E10-D061). Load checks the DSN and the
// registry settings and does not dial. Run creates a Postgres pool and does not wait for it to connect;
// readiness watches the store, which is in the same Postgres (E10-D048, E25-D002). With Postgres down, writes return
// 503 and audit entries are lost (E10-D031, E21-D029). Create and end of a session, the
// session_records row, and reconcile are E10-D068–E10-D073. W5 deletion runs in that same reconcile
// and on DELETE /api/v1/sessions/{id} (E10-D080–E10-D085): Postgres is closed first, and a down
// Postgres deletes nothing. A catalog
// request dials the registry named by the repository (E10-D057, E10-D122).
// Either of the command's file flags may be "-" to read that file from stdin; only one of them may.
//
// Settings are three kinds (E10-D023), the same split cmd/mftiko-api parses. The deployment JSON is the file
// mftiko-store roles reads (E10-D012, E13-D012). The API JSON is:
//
//	users[].name, users[].token_sha256   static tokens for programs, stored as SHA-256 (E10-D009, E10-D055, E26-D005)
//	public_url, oauth                     optional Google and Discord sign-in (E26-D004)
//	allow                                 strategy repository allowlist; "*" or host plus path prefix (E10-D122)
//	registry_creds                        Docker config.json path; empty is anonymous (E10-D123)
//	plain_http_hosts                      hosts that use http; empty uses https (E10-D124)
//	retention                             W5 retention, Go duration, default 168h (E10-D017)
//	unavailable_after                     store unavailable threshold, Go duration, default 15s (E10-D014)
//	listen                                listen address, default :8080 (E10-D029)
//	shutdown_timeout                      drain limit after SIGTERM, Go duration, default 10s (E10-D027)
//	td_replica_grace                      how long a replica stays after its last session, Go duration, default 10s; must be >= the TD agent's -linger (E21-D050, E21-D058)
//
// Account kinds are not in either JSON file. The command sets Config.Kinds from the exchange registry
// (E10-D034). This package does not import exchange. Kind.Exchange is filled by the command from the registry
// (E21-D031). Creating an account stores an account-key AEAD of the credentials and a sealbox for that TD
// instance's public key (E06-D013, E21-D003, E21-D028). Neither is returned (E10-D063).
//
// A TD instance's public key is not in either JSON file. The API reads /td/{inst}/pubkey from the store
// and does not keep a fallback (E21-D004, E21-D064). A config that still has td_keys fails Load.
// A zero or omitted duration takes the default. Secrets are not in either JSON file. They are
// the account key ring (MFTIKO_ACCOUNT_KEYS, flag -account-keys; E21-D020), the Postgres DSN
// (MFTIKO_POSTGRES_DSN, flag -postgres-dsn) and the OAuth client secrets (E26-D004). The flag overrides the environment variable, as
// it does for the controller. Account keys are v<version>:<standard base64 of 32 bytes>, comma-separated;
// the first key encrypts and the rest only decrypt. A missing or malformed ring fails startup.
// Every replica re-encrypts credentials whose key_version is not the current key, in small
// SELECT … FOR UPDATE SKIP LOCKED batches, with no leader (E21-D026, E21-D032). That pass does
// not change sealed_credentials, revision, or updated_at, and does not write the store (E21-D033).
//
// Load validates all of that, including plain-HTTP hosts and the credentials file, and does not dial Postgres or a
// registry (E10-D024, E10-D060). Run opens a Postgres pool without waiting for a connection (E10-D048). Catalog requests are what dial the registry (E10-D057). A token should be at least 32 random bytes; the
// file stores only the SHA-256, so a shorter value that was hashed in is still accepted (E10-D055). The README has
// the generation command.
// Run dials the store and keeps one Mirror on the whole /mftiko/v1/ keyspace, not one mirror per prefix (E10-D025).
// /healthz is 200 while the process is up. /readyz is 200 while the store is available and 503 otherwise, and during
// shutdown; the body lists every region, all with the state of the one store (E10-D026, E10-D027, E25-D002). GET and HEAD /metrics are Prometheus text for this process, matched before static files,
// unauthenticated, and not in the OpenAPI document (E12-D038). SIGTERM marks readiness 503, stops accepting, waits for in-flight requests up to
// shutdown_timeout and returns nil so the process exits 0. SIGINT takes that same path.
//
// The console files are read from disk when a web directory is set (web/build), not embedded. The directory is
// opened once (os.Root), so replacing it needs a restart (E10-D114). A path that is not
// under /api/ and does not name a file returns index.html. With no web directory the server has only the API
// routes (E10-D028). A certificate and key together serve HTTPS with HTTP/2; without them the listener is plaintext
// HTTP for development (E10-D029).
package api
