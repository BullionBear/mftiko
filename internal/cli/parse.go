package cli

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"time"

	apiv1 "github.com/BullionBear/mftiko/contract/gen/api/v1"
)

var errHelp = errors.New("help")

// flagValue matches the flag package's `invalid value %q for flag` wrapper so a
// token passed as a flag value is not echoed (E11-D003).
var flagValue = regexp.MustCompile(`invalid value "(?:[^"\\]|\\.)*" for flag`)

const usageLine = "usage: mftiko [flags] <command> [arguments]\n       mftiko [flags] <resource> <action> [arguments]"

const generalHelp = usageLine + `

commands:
  login         sign in with a username and a password, and store the session
  logout        end that session and forget it
  whoami        call GET /auth/me and print the user
  strategy      list the tags of one strategy repository
  instance      list instances, show one, and retire one
  account-kind  list account kinds
  account       list, show, create, update, and delete trading accounts
  session       create a session from one file, and list, show, end, delete, watch, and read logs
  record        list session records and show one
  version       print the CLI release and the api.v1 version it was built against
  help          show this help

flags:
  -context name   context in the config file, or set MFTIKO_CONTEXT (they must match if both are set)
  -timeout 30s    HTTP client timeout, a Go duration greater than 0
  -o json         write the API body unchanged; the default is a table
  -limit N        cap the total number of rows for strategy list, account list, session list, and record list
  -cursor value   fetch one page for strategy list, account list, session list, and record list
  -v              print X-Request-Id on success
  -yes            allow a destructive command when stdin is not a terminal
  -wait target    session create: wait for a phase or terminal; session end: wait for terminal
  -wait-timeout   how long --wait may run (default 10m)
  -version        print the release and exit, the same as mftiko version

The config file is ~/.config/mftiko/config.yaml and its mode must not be wider
than 0600. It holds named contexts:

  contexts:
    dev:
      url: http://127.0.0.1:8080/api/v1
      insecure_http: true

url is the API client's server and includes /api/v1. login writes a session
into the context. A program uses a static token from the API's config instead,
in MFTIKO_TOKEN, which wins over the context. Neither a token nor a password is
a flag.
Plain HTTP is refused unless the context sets insecure_http: true.

strategy list follows next_cursor until the list ends.
Each request uses limit=1000. -limit N caps the total number of rows.
-cursor fetches only that page, and -o json writes that page unchanged.
-limit and -cursor cannot both be set. account list, session list, and record list use the same two flags.
`

const strategyHelp = `usage: mftiko strategy list <repository>

list calls GET /strategies?repository=<repository>.
repository is the full path, for example ghcr.io/acme/md_watch.

The table shows each tag and its full digest. A row is marked latest when
its digest equals the latest tag, including when that tag is not on this page.

list reads every page. Each request uses limit=1000.
-limit N caps the total number of rows. -cursor fetches one page, and
-o json writes that page unchanged. The two flags cannot both be set.
Across pages, -o json keeps repository and latest with the merged items.
`

const instanceHelp = `usage: mftiko instance list
       mftiko instance show <name>
       mftiko instance retire <name>

list calls GET /instances. show calls GET /instances/{name}.
The table includes the plane, whether the agent is present, and last_known.
A missing agent, or last_known true, is not present.
If the response has unavailable_regions or controller_absent, one warning
is printed to stderr and the exit code stays 0. A 503 for one instance is
region_unavailable.

retire calls POST /instances/{name}/retire. It asks for confirmation.
On a terminal, --yes does not skip the question. Off a terminal, --yes is
required. The agent must already be stopped: a present agent record is
conflict (13). A repeat while the agent is absent succeeds.
`

const accountKindHelp = `usage: mftiko account-kind list

Call GET /account-kinds. The table shows trades, key_types, passphrase, and supported.
`

const loginHelp = `usage: mftiko login [-username NAME]

Ask for a username and a password, the same as in the console, and write the
session into the selected context. It lasts 30 days, or until logout or a new
password. The password is not shown, and it is not stored. The context's url
must already be in the config file.

With -username and a stdin that is not a terminal, the password is the first
line of stdin. Without -username, such a stdin is one static token of the API's
config, which is stored when GET /auth/me accepts it.
`

const logoutHelp = `usage: mftiko logout

End the session of the selected context and remove it from the config file.
`

const versionHelp = `usage: mftiko version

Print the CLI release (version, commit, build time) and the api.v1 version it
was built against. -o json writes {"version","commit","built","api_version"}.
It reads no config and calls no API.
`

const whoamiHelp = `usage: mftiko whoami

Call GET /auth/me and print the user. The default is a table with local times.
-o json writes the API body unchanged.
`

const accountHelp = `usage: mftiko account list|show|create|update|delete

list
  mftiko account list [-limit N] [-include-deleted true]
  mftiko account list [-cursor TOKEN] [-include-deleted true]

-limit and -cursor cannot both be set. -include-deleted true lists soft-deleted
accounts. Omit it, or pass false, to list live accounts only.

show
  mftiko account show <api_id> [-include-deleted true]

create
  mftiko account create -name NAME -kind KIND
      -exch-account-uid UID [-exchange NAME]
      [-key-type hmac|ed25519]
      [-key-file PATH] [-secret-file PATH] [-passphrase-file PATH]
      [-worker REPOSITORY:TAG|REPOSITORY@DIGEST] [-worker-params FILE]

update
  mftiko account update <api_id>
      [-key-type hmac|ed25519]
      [-key-file PATH] [-secret-file PATH] [-passphrase-file PATH]
      [-worker REPOSITORY:TAG|REPOSITORY@DIGEST|none] [-worker-params FILE]

delete
  mftiko account delete <api_id>

Credential values are read from files or, on a terminal, without echo. They are
never flag values. "-" reads that one file from stdin, and at most one file may
be "-". An ed25519 secret is sent unchanged, including newlines; on a terminal
end it with EOF. HMAC key, secret, and passphrase values lose one trailing
newline. A kind with one key type uses it. A kind with several requires
-key-type. Giving any credential file on update replaces the whole set. With
none, update keeps the stored ciphertext. -exch-account-uid is required on
create. Leading and trailing spaces are removed before it is sent. delete asks
for confirmation.

-worker runs your own TD worker for the account instead of the built-in one
(PROTOCOL section 14). The API resolves a tag to a digest, so a tag that moves
later changes nothing: update again to follow it. -worker-params is a JSON
object in a file; it is stored as plain text, so it is no place for a
credential. On update, -worker replaces both, and -worker none goes back to the
built-in worker. A worker that is running is replaced at once.

-exchange registers an account of a kind that account-kind list does not have,
such as -kind IBKR -exchange ibkr. It needs -key-type, and a -worker to trade.
`

const sessionHelp = `usage: mftiko session create -f FILE
       mftiko session list|show|end|delete|watch|logs|export-logs

create reads one YAML or JSON session file and calls POST /sessions.
-f - reads stdin. YAML and JSON use the same parser. Numbers are sent as
written. A repeated key is an error. A number that is not legal JSON, such
as 0755, 0x1F, 0o17, .inf, or .nan, is an error and names its line; quote it.
true and false are booleans. no, on, yes, and off are strings.

Each run sends a new UUID as Idempotency-Key. -idempotency-key sets that
value. A connection failure or a timeout is retried at most 3 times, after
1s, 2s, and 4s, with the same key and body. Every error prints the key.
The same key with a different body is a conflict and prints
此 key 已用於不同內容 and the key.

Success prints the session id and the strategy digest the API resolved.
-o json writes the API body unchanged. The client does not repeat the API's
validation.

list
  mftiko session list [-phase PHASE] [-active true|false] [-sts-instance NAME]
  mftiko session list [-limit N]
  mftiko session list [-cursor TOKEN]

-phase may be repeated. -active is true or false. -limit and -cursor cannot
both be set. Each request uses limit=1000 and follows next_cursor. -limit N
caps the total number of rows. -cursor fetches one page.

show
  mftiko session show <id>

end
  mftiko session end <id>

delete
  mftiko session delete <id>

show prints the spec summary, status, each demand ack, exit information, and
the log location. The strategy field shows id, name, and the first 7 characters
of the digest with a leading sha256: removed. -o json keeps the full digest.
A log path is <sts_instance> <host>:<path>. When the STS agent
record is the last known value, the log section says 最後已知，agent 目前不在線.
The command does not read the log file. end asks for confirmation; a session
that has already ended still succeeds. delete asks for confirmation. A session
that is not terminal exits 14 and says to run session end first.

watch
  mftiko session watch [id]

Without an id, a terminal redraws the session table. -o json, or any stdout
that is not a terminal, writes one JSON object per event. With an id, a
terminal redraws the session show screen. session_removed prints
mftiko: session <id> removed and exits 0.

create --wait PHASE waits until that phase. create --wait terminal and
end --wait wait until the session is terminal. --wait-timeout is 10m unless
set. The result line names the outcome and the exit code together:
done (0), ended_by_spec (0), failed (30), init_failed (31), crashed (32),
hung (33), unknown (34), deps_failed (35), deps_timeout (36),
invalid_spec (37), 等待逾時 (38), 等待中 session 被刪除 (39).
A named phase that is reached exits 0 and names that phase.

logs
  mftiko session logs <id> [-f] [--tail N] [--stream stdout|stderr]
  mftiko session logs --latest [-f] [--tail N] [--stream stdout|stderr]

logs calls GET /sessions/{id}/logs. Worker stdout is written to stdout and
worker stderr to stderr. --stream stdout or --stream stderr writes only that
stream. The API still sends both. A gap prints one stderr line:
mftiko: some output was rotated out.
-f and --follow ask the API to follow. They are boolean only on this command.
session create -f is still the session file. --tail N is the number of lines,
including 0. Omit --tail to read from the start.
--latest and the session id cannot both be set. --latest lists sessions and
picks the newest created_at. An equal time keeps the greater session id.
A missing created_at is older than any timestamp. No session is
not_found (12).
An end event exits 0, including eof, terminal, and removed.
If the stream ends before end, the command reconnects with Last-Event-ID.
The first failure waits 1s, then 2s, 4s, 8s, 16s, and 30s. A failure after
the 30s wait exits 2 and says reconnect exhausted. Any byte resets the next
wait to 1s. This HTTP client has no timeout. A problem response is not
retried: logs_unavailable is exit 22. A plain 404 that is not a problem
says API 版本太舊 and exits 1. -o is not used.

export-logs
  mftiko session export-logs <id> [-o FILE]
  mftiko session export-logs --latest [-o FILE]

export-logs calls GET /sessions/{id}/logs/export and writes the tar.gz.
The default name is mftiko-<id>-logs-<UTC time>.tar.gz in the current
directory. The UTC time is 20060102T150405Z. -o sets the path and is not
json. An existing path is not overwritten and exits 1. The bytes are written
to a temporary file in the same directory and linked into place only when
the gzip and tar are complete and contain a regular file named manifest.json.
A truncated archive, or one without that file, is deleted and exits 2.
The command does not check the manifest sha256. --timeout bounds this
download. logs_unavailable is exit 22. A plain 404 that is not a problem
says API 版本太舊 and exits 1. --latest works the same way as logs.
`

const recordHelp = `usage: mftiko record list|show

list
  mftiko record list [-session-id ID] [-strategy-id ID] [-created-by NAME]
      [-api-id ID] [-created-after TIME] [-created-before TIME]
  mftiko record list [-limit N]
  mftiko record list [-cursor TOKEN]

TIME is RFC 3339, or YYYY-MM-DD at local midnight. Relative times are
rejected. -api-id is an integer from 1 to 9007199254740991. It keeps records
whose spec names that account, including sessions whose spec was deleted.
-limit and -cursor cannot both be set. Each request uses
limit=1000 and follows next_cursor. -limit N caps the total number of rows.
-cursor fetches one page.

show
  mftiko record show <record_id>

A record stays readable after the session spec is deleted.
`

type options struct {
	username       stringOpt
	context        string
	contextSet     bool
	timeout        time.Duration
	output         string
	limit          int
	limitSet       bool
	cursor         string
	cursorSet      bool
	verbose        bool
	yes            bool
	version        bool
	name           stringOpt
	kind           stringOpt
	tdInstance     stringOpt
	exchAccountUid stringOpt
	includeDeleted boolOpt
	keyFile        stringOpt
	secretFile     stringOpt
	passFile       stringOpt
	keyType        stringOpt
	exchange       stringOpt
	worker         stringOpt
	workerParams   stringOpt
	file           stringOpt
	idemKey        stringOpt
	phase          stringList
	active         boolOpt
	stsInstance    stringOpt
	sessionID      stringOpt
	strategyID     stringOpt
	createdBy      stringOpt
	createdAfter   stringOpt
	createdBefore  stringOpt
	apiID          stringOpt
	wait           waitOpt
	waitTimeout    time.Duration
	waitTimeoutSet bool
	follow         bool
	tail           int
	tailSet        bool
	stream         string
	streamSet      bool
	latest         bool
	exportPath     string
	exportPathSet  bool
}

type stringOpt struct {
	v   string
	set bool
}

func (s *stringOpt) String() string { return s.v }

func (s *stringOpt) Set(v string) error {
	s.v = v
	s.set = true
	return nil
}

type durationOpt struct {
	v   time.Duration
	set bool
}

func (d *durationOpt) String() string {
	if !d.set {
		return "30s"
	}
	return d.v.String()
}

type intOpt struct {
	v   int
	set bool
}

func (n *intOpt) String() string {
	if !n.set {
		return ""
	}
	return strconv.Itoa(n.v)
}

func (n *intOpt) Set(s string) error {
	v, err := strconv.Atoi(s)
	if err != nil || v < 1 {
		return errors.New("must be a positive integer")
	}
	n.v = v
	n.set = true
	return nil
}

// tailOpt is --tail. Zero is a real count. A negative value is rejected and
// is not echoed (E14-D012, E11-D003).
type tailOpt struct {
	v   int
	set bool
}

func (n *tailOpt) String() string {
	if !n.set {
		return ""
	}
	return strconv.Itoa(n.v)
}

func (n *tailOpt) Set(s string) error {
	v, err := strconv.Atoi(s)
	if err != nil || v < 0 {
		return errors.New("must be a non-negative integer")
	}
	n.v = v
	n.set = true
	return nil
}

// streamOpt is --stream. The value is stdout or stderr. The error does not
// include the value, so a token passed here is not echoed (E11-D003, E14-D032).
type streamOpt struct {
	v   string
	set bool
}

func (s *streamOpt) String() string { return s.v }

func (s *streamOpt) Set(v string) error {
	if v != "stdout" && v != "stderr" {
		return errors.New("must be stdout or stderr")
	}
	s.v = v
	s.set = true
	return nil
}

type boolOpt struct {
	v   bool
	set bool
}

func (b *boolOpt) String() string {
	if !b.set {
		return ""
	}
	return strconv.FormatBool(b.v)
}

func (b *boolOpt) Set(s string) error {
	switch s {
	case "true":
		b.v = true
	case "false":
		b.v = false
	default:
		return errors.New("must be true or false")
	}
	b.set = true
	return nil
}

// stringList collects repeated values of one flag, such as -phase.
type stringList struct {
	v   []string
	set bool
}

func (s *stringList) String() string { return strings.Join(s.v, ",") }

func (s *stringList) Set(v string) error {
	s.v = append(s.v, v)
	s.set = true
	return nil
}

// waitOpt is --wait. "true" is the boolean form (end --wait). A phase name
// or the word terminal is the create target. Anything else is a usage error
// and is not echoed.
type waitOpt struct {
	set    bool
	target string
}

func (w *waitOpt) String() string { return w.target }

func (w *waitOpt) Set(s string) error {
	if s == "true" {
		w.set = true
		w.target = ""
		return nil
	}
	if s == waitTargetTerminal || apiv1.Phase(s).Valid() {
		w.set = true
		w.target = s
		return nil
	}
	return errors.New("must be a phase or terminal")
}

func waitValue(s string) bool {
	if s == "" || strings.HasPrefix(s, "-") {
		return false
	}
	return s == waitTargetTerminal || apiv1.Phase(s).Valid()
}

func (d *durationOpt) Set(s string) error {
	v, err := time.ParseDuration(s)
	if err != nil {
		return errors.New("invalid duration")
	}
	if v <= 0 {
		return errors.New("must be positive")
	}
	d.v = v
	d.set = true
	return nil
}

func parseArgs(args []string) (options, []string, error) {
	flags, pos, err := splitArgs(args)
	if err != nil {
		return options{}, nil, err
	}
	var context stringOpt
	var timeout durationOpt
	var output stringOpt
	var outputLong stringOpt
	var username, name, kind, tdInstance, exchAccountUid stringOpt
	var exchange, worker, workerParams stringOpt
	var includeDeleted boolOpt
	var keyFile, secretFile, passFile, keyType, cursor stringOpt
	var stsInstance, sessionID, strategyID, createdBy, createdAfter, createdBefore, apiID stringOpt
	var phase stringList
	var active boolOpt
	var file, idemKey stringOpt
	var wait waitOpt
	var waitTimeout durationOpt
	var limit intOpt
	var tail tailOpt
	var stream streamOpt
	var follow, followLong bool
	logsCmd := len(pos) >= 2 && pos[0] == "session" && pos[1] == "logs"
	exportCmd := len(pos) >= 2 && pos[0] == "session" && pos[1] == "export-logs"
	fs := flag.NewFlagSet("mftiko", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.Usage = func() {}
	fs.Var(&context, "context", "config context")
	fs.Var(&timeout, "timeout", "HTTP timeout")
	fs.Var(&output, "o", "json or the default table")
	fs.Var(&outputLong, "output", "json or the default table")
	fs.Var(&limit, "limit", "cap the total number of rows")
	fs.Var(&cursor, "cursor", "fetch one page")
	verbose := fs.Bool("v", false, "print X-Request-Id on success")
	verboseLong := fs.Bool("verbose", false, "print X-Request-Id on success")
	yes := fs.Bool("yes", false, "confirm a destructive command off a terminal")
	version := fs.Bool("version", false, "print the release and exit")
	fs.Var(&username, "username", "who to log in as")
	fs.Var(&name, "name", "account name")
	fs.Var(&kind, "kind", "account kind")
	fs.Var(&tdInstance, "td-instance", "TD instance")
	fs.Var(&exchAccountUid, "exch-account-uid", "exchange account id")
	fs.Var(&includeDeleted, "include-deleted", "true or false")
	fs.Var(&keyFile, "key-file", "file to read the credential key from")
	fs.Var(&secretFile, "secret-file", "file to read the credential secret from")
	fs.Var(&passFile, "passphrase-file", "file to read the credential passphrase from")
	fs.Var(&keyType, "key-type", "hmac or ed25519")
	fs.Var(&exchange, "exchange", "exchange of a kind the platform does not know")
	fs.Var(&worker, "worker", "declared TD worker, REPOSITORY:TAG or REPOSITORY@DIGEST")
	fs.Var(&workerParams, "worker-params", "JSON file with the worker's params")
	fs.Var(&phase, "phase", "session phase; may be repeated")
	fs.Var(&active, "active", "true or false")
	fs.Var(&stsInstance, "sts-instance", "STS instance")
	fs.Var(&sessionID, "session-id", "session id")
	fs.Var(&strategyID, "strategy-id", "strategy id")
	fs.Var(&createdBy, "created-by", "user who created the record")
	fs.Var(&apiID, "api-id", "account api_id named by the spec")
	fs.Var(&createdAfter, "created-after", "RFC 3339 or YYYY-MM-DD")
	fs.Var(&createdBefore, "created-before", "RFC 3339 or YYYY-MM-DD")
	if logsCmd {
		// -f is the session file everywhere except session logs, where it
		// follows the stream (E14-D031). --follow is that command only.
		fs.BoolVar(&follow, "f", false, "follow the log stream")
		fs.BoolVar(&followLong, "follow", false, "follow the log stream")
	} else {
		fs.Var(&file, "f", "session file, or - for stdin")
	}
	fs.Var(&tail, "tail", "log lines to read, including zero")
	fs.Var(&stream, "stream", "stdout or stderr")
	latest := fs.Bool("latest", false, "the newest session")
	fs.Var(&idemKey, flagPair("idempotency", "key"), "Idempotency-Key for this run")
	fs.Var(&wait, "wait", "phase, terminal, or the boolean form")
	fs.Var(&waitTimeout, "wait-timeout", "how long --wait may run")
	if err := fs.Parse(append(flags, pos...)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return options{}, nil, errHelp
		}
		return options{}, nil, errors.New(flagValue.ReplaceAllString(err.Error(), "invalid value for flag"))
	}
	opt := options{
		context:        context.v,
		contextSet:     context.set,
		timeout:        30 * time.Second,
		limit:          limit.v,
		limitSet:       limit.set,
		cursor:         cursor.v,
		cursorSet:      cursor.set,
		verbose:        *verbose || *verboseLong,
		yes:            *yes,
		version:        *version,
		username:       username,
		name:           name,
		kind:           kind,
		tdInstance:     tdInstance,
		exchAccountUid: exchAccountUid,
		includeDeleted: includeDeleted,
		keyFile:        keyFile,
		secretFile:     secretFile,
		passFile:       passFile,
		keyType:        keyType,
		exchange:       exchange,
		worker:         worker,
		workerParams:   workerParams,
		file:           file,
		idemKey:        idemKey,
		phase:          phase,
		active:         active,
		stsInstance:    stsInstance,
		sessionID:      sessionID,
		strategyID:     strategyID,
		createdBy:      createdBy,
		createdAfter:   createdAfter,
		createdBefore:  createdBefore,
		apiID:          apiID,
		wait:           wait,
		waitTimeout:    waitTimeout.v,
		waitTimeoutSet: waitTimeout.set,
		follow:         follow || followLong,
		tail:           tail.v,
		tailSet:        tail.set,
		stream:         stream.v,
		streamSet:      stream.set,
		latest:         *latest,
	}
	if timeout.set {
		opt.timeout = timeout.v
	}
	var chosen string
	var chosenSet bool
	switch {
	case output.set && outputLong.set && output.v != outputLong.v:
		return options{}, nil, errors.New("-o and -output differ")
	case output.set:
		chosen, chosenSet = output.v, true
	case outputLong.set:
		chosen, chosenSet = outputLong.v, true
	}
	if exportCmd {
		// -o is the archive path on export-logs, not the json switch (E14-D035).
		if chosenSet && chosen == "" {
			return options{}, nil, errors.New("-o needs a path")
		}
		opt.exportPath = chosen
		opt.exportPathSet = chosenSet
	} else {
		opt.output = chosen
		if opt.output != "" && opt.output != "json" {
			return options{}, nil, errors.New("-o must be json")
		}
	}
	if opt.contextSet && strings.TrimSpace(opt.context) == "" {
		return options{}, nil, errors.New("-context needs a name")
	}
	opt.context = strings.TrimSpace(opt.context)
	return opt, fs.Args(), nil
}

var (
	valueFlags = map[string]bool{
		"context": true, "timeout": true, "o": true, "output": true,
		"username": true, "name": true, "kind": true, "td-instance": true, "exch-account-uid": true,
		"include-deleted": true,
		"key-file":        true, "secret-file": true, "passphrase-file": true, "key-type": true,
		"exchange": true, "worker": true, "worker-params": true,
		"limit": true, "cursor": true,
		"phase": true, "active": true, "sts-instance": true,
		"session-id": true, "strategy-id": true, "created-by": true, "api-id": true,
		"created-after": true, "created-before": true,
		"f": true, "idempotency-key": true,
		"wait-timeout": true,
		"tail":         true, "stream": true,
	}
	boolFlags = map[string]bool{
		"v": true, "verbose": true, "yes": true, "version": true, "h": true, "help": true,
		"latest": true,
	}
)

// splitArgs pulls flags in front of positionals so flag.FlagSet sees every
// flag, including ones written after the command. Unknown flags fail here,
// and the error names the flag without its value.
// session logs treats -f and --follow as booleans. Every other command still
// takes -f as the session file (E14-D031).
func splitArgs(args []string) (flags, pos []string, err error) {
	if isSessionLogs(args) {
		return splitKind(args, true)
	}
	return splitKind(args, false)
}

func isSessionLogs(args []string) bool {
	_, pos, err := splitKind(args, true)
	if err != nil {
		return false
	}
	return len(pos) >= 2 && pos[0] == "session" && pos[1] == "logs"
}

func splitKind(args []string, logFollow bool) (flags, pos []string, err error) {
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			pos = append(pos, args[i+1:]...)
			break
		}
		if a == "-" || !strings.HasPrefix(a, "-") {
			pos = append(pos, a)
			continue
		}
		body := strings.TrimLeft(a, "-")
		name, _, _ := strings.Cut(body, "=")
		if name == "" {
			return nil, nil, fmt.Errorf("flag provided but not defined: %s", a)
		}
		switch {
		case logFollow && (name == "f" || name == "follow"):
			flags = append(flags, a)
		case boolFlags[name]:
			flags = append(flags, a)
		case name == "wait":
			if strings.Contains(body, "=") {
				flags = append(flags, a)
				continue
			}
			if i+1 < len(args) && waitValue(args[i+1]) {
				flags = append(flags, a, args[i+1])
				i++
				continue
			}
			flags = append(flags, "-wait=true")
		case valueFlags[name]:
			if strings.Contains(body, "=") {
				flags = append(flags, a)
				continue
			}
			if i+1 >= len(args) {
				return nil, nil, fmt.Errorf("flag needs an argument: -%s", name)
			}
			flags = append(flags, a, args[i+1])
			i++
		default:
			return nil, nil, fmt.Errorf("flag provided but not defined: -%s", name)
		}
	}
	return flags, pos, nil
}
