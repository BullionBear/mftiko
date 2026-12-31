#!/usr/bin/env bash
# Drives the MD, TD and end-to-end acceptance in deploy/accept (README.md is the runbook).
#
#   accept.sh up                 build bin/linux, NATS creds, start the stack, migrate, push the conn and
#                                account workers to the registry as latest, the store's roles, SYM (gRPC on
#                                runner:7450, token in data/work/sym/token)
#   accept.sh sym-grpc           the SYM gRPC smoke (E22-08) with grpcurl from another container: the
#                                five unary RPCs, no token and a wrong one refused, and WatchChanges
#                                hearing a changed after a refresh
#   accept.sh agent              start an md-agent (log /work/agent-<n>.log); refuses if one runs
#   accept.sh stop-agent         SIGTERM the md-agent; its shims and conn workers stay
#   accept.sh bg NAME ARGS...    run mftiko-md-accept ARGS in the background, log /work/NAME.log
#   accept.sh stop NAME          SIGINT that background run, wait, and fail if it failed
#   accept.sh ARGS...            run mftiko-md-accept ARGS in the runner (demand, acks, late, cut, ...)
#   accept.sh ps                 the runner's processes
#   accept.sh sh                 a shell in the runner
#   accept.sh down               stop everything and drop the volumes; data/work stays
#
# TD (E6-12..E6-14), on the same stack:
#
#   accept.sh td-up              the TD instance's seal key
#   accept.sh td-agent           start a td-agent (log /work/td-agent-<n>.log); refuses if one runs
#   accept.sh stop-td-agent      SIGTERM the td-agent; its shims and account workers stay
#   accept.sh td ARGS...         run mftiko-td-accept ARGS in the runner (account, demand, submit, cut, ...)
#   accept.sh td-bg NAME ARGS... run mftiko-td-accept ARGS in the background, log /work/NAME.log
#
# E10-19, end to end through mftiko-api, on the same stack (logs in data/work/e2e/):
#
#   accept.sh e2e-up             hello in the registry, the API's config, the controller,
#                                sts1, sts2, the MD and TD agents, and API replicas a (:8080, published
#                                on 127.0.0.1:18080) and b (:8081); web/build is the console
#   accept.sh e2e ARGS...        run mftiko-api-accept ARGS in the runner (main, ticker, invalid, ...;
#                                cli main|faults|inputs|logs|store STEP drives the mftiko CLI instead, E11-09;
#                                cli inputs uploads a data artifact and runs hello with it, E15-07;
#                                cli logs reads, follows and exports session logs, E14-08)
#   accept.sh e2e-all            every flow, with the controller and Postgres stopped and started around
#                                absent and store
#   accept.sh pms                the PMS acceptance (E21-09): probes on two api_ids, sts2 stopped and
#                                retired, then mftiko-pms-sim checked against them. Retires sts2: run last
#   accept.sh console-smoke      the Playwright smoke (web/e2e) against replica a, from this host
#   accept.sh controller | stop-controller
#   accept.sh sts-agent NAME | stop-sts-agent NAME
#   accept.sh api a|b | stop-api a|b
#
# ACCEPT_VENUE (default BinanceUM) is the venue SYM refreshes at up; ACCEPT_SYM_FEEDS (default
# BinanceUM/Perp,BinanceUM/Future) the tables it serves. The conn worker loads every category of
# its venue, so list them all. ACCEPT_TICKER is shown after the refresh.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
compose=(docker compose -f "$here/compose.yaml")
venue=${ACCEPT_VENUE:-BinanceUM}
feeds=${ACCEPT_SYM_FEEDS:-BinanceUM/Perp,BinanceUM/Future}
ticker=${ACCEPT_TICKER:-BinanceUM_Perp_BTCUSDT}
td_inst=${ACCEPT_TD_INSTANCE:-td1}

run() { "${compose[@]}" exec -T runner "$@"; }
tool() { run /mftiko/mftiko-md-accept "$@"; }
tdtool() { run /mftiko/mftiko-td-accept "$1" -instance "$td_inst" "${@:2}"; }
running() { run pgrep -f "^$1" >/dev/null 2>&1; }
e2etool() { run /mftiko/mftiko-api-accept "$@"; }
# dsn ROLE is the store as that role, for a command run in the runner: every process has a role of its own (E25-D009).
dsn() { echo "MFTIKO_POSTGRES_DSN=postgres://$1:\$(cat /work/pg/$1)@postgres:5432/mftiko?sslmode=disable"; }

up() {
	local arch=${ACCEPT_GOARCH:-$(go env GOARCH)}
	echo "building linux/$arch into bin/linux"
	(cd "$repo" && GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go build -o bin/linux/ \
		./cmd/mftiko-md-agent ./cmd/mftiko-md-conn ./cmd/mftiko-shim ./cmd/mftiko-sym ./cmd/mftiko-md-accept \
		./cmd/mftiko-td-agent ./cmd/mftiko-td-account ./cmd/mftiko-td-accept ./cmd/mftiko-seal \
		./cmd/mftiko-controller ./cmd/mftiko-sts-agent ./cmd/mftiko-api ./cmd/mftiko-api-accept ./cmd/mftiko-pack ./cmd/mftiko \
		./cmd/mftiko-migrate ./cmd/mftiko-store ./cmd/mftiko-user ./cmd/mftiko-pms-sim &&
		GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go build -o bin/linux/examples/ ./examples/strategies/hello ./examples/strategies/chatter \
			./examples/strategies/pmsprobe)
	mkdir -p "$here/data/work"
	(cd "$repo" && go run ./cmd/mftiko-nats-dev -out "$here/data/nats" >/dev/null)
	"${compose[@]}" up -d --wait
	# Empty database (E12-D031). A database the old accept.sh loop already migrated needs the
	# one-time schema_migrations insert in docs/operations.md before this will succeed.
	run /mftiko/mftiko-migrate up
	run sh -c 'mkdir -p -m 700 /work/pg && /mftiko/mftiko-store roles -in /deployment.json -apply -secrets /work/pg'
	# The agents run the conn and account workers from the registry's latest, as in production (E12-02).
	run sh -c '/mftiko/mftiko-pack -kind md.conn -bin /mftiko/mftiko-md-conn -name mftiko-md-conn \
		-repo registry:5000/bullionbear/mftiko-md-conn -tag latest -plain-http &&
		/mftiko/mftiko-pack -kind td.account -bin /mftiko/mftiko-td-account -name mftiko-td-account \
		-repo registry:5000/bullionbear/mftiko-td-account -tag latest -plain-http'
	tool creds -nats-dir /nats -out /work/observer.creds
	# The PMS stand-in's user: sym, its change notes and _INBOX_pms only (E21-D009).
	tool creds -nats-dir /nats -pms -out /work/pms.creds
	# SymService over gRPC (E22-D007), h2c on :7450 inside the runner. The token is made once; the
	# token file is rewritten. A SYM left from an older up without gRPC keeps running: down first.
	mkdir -p "$here/data/work/sym"
	[ -s "$here/data/work/sym/token" ] || (umask 077 && openssl rand -hex 32 >"$here/data/work/sym/token")
	(umask 077 && printf 'accept %s\n' "$(tr -d '\n' <"$here/data/work/sym/token")" >"$here/data/work/sym/grpc-tokens")
	if ! running /mftiko/mftiko-sym; then
		run sh -c "nohup /mftiko/mftiko-sym -feeds '$feeds' -nats-creds /nats/creds/sym-dev.creds \
			-grpc-addr :7450 -grpc-token-file /work/sym/grpc-tokens >/work/sym.log 2>&1 &"
		sleep 2
	fi
	tool refresh -venue "$venue" -ticker "$ticker"
}

agent() {
	if running /mftiko/mftiko-md-agent; then
		echo "an md-agent is running" >&2
		exit 1
	fi
	local n account
	n=$(run sh -c 'ls /work/agent-*.log 2>/dev/null | wc -l')
	n=$((n + 1))
	account=$(sed -n 's/.*"account": "\(A[A-Z0-9]*\)".*/\1/p' "$here/data/nats/manifest.json")
	run sh -c "mkdir -p /var/md && $(dsn dev) nohup /mftiko/mftiko-md-agent -instance dev -topology /deployment.json \
		-work-dir /var/md -shim /mftiko/mftiko-shim -registry registry:5000 -plain-http -data /var/md/data \
		-nats-creds /nats/creds/md-dev.creds -endpoints /endpoints/ws.json -rest-endpoints /endpoints/rest.json \
		-nats-account $account -source-signing-key /nats/keys/md-source-dev.nk -plain-http-hosts registry:5000 \
		>/work/agent-$n.log 2>&1 &"
	echo "md-agent started, log data/work/agent-$n.log"
}

td_up() {
	run sh -c 'test -f /work/td-seal.key || /mftiko/mftiko-seal keygen -key /work/td-seal.key'
}

td_agent() {
	if running /mftiko/mftiko-td-agent; then
		echo "a td-agent is running" >&2
		exit 1
	fi
	local n account
	n=$(run sh -c 'ls /work/td-agent-*.log 2>/dev/null | wc -l')
	n=$((n + 1))
	account=$(sed -n 's/.*"account": "\(A[A-Z0-9]*\)".*/\1/p' "$here/data/nats/manifest.json")
	# -rest-endpoints is keyed by account kind; the venue names in rest.json are the kinds' too. The
	# private stream and the trade websocket follow from the testnet REST host. OKX has no testnet
	# host: -simulated is its demo trading (the x-simulated-trading header and the demo private
	# socket). The other venues ignore it.
	run sh -c "mkdir -p /var/td && $(dsn "$td_inst") nohup /mftiko/mftiko-td-agent -instance $td_inst -topology /deployment.json \
		-work-dir /var/td -shim /mftiko/mftiko-shim -registry registry:5000 -plain-http -data /var/td/data \
		-nats-account $account -nats-signing-key /nats/keys/mftiko-signing.nk -seal-key /work/td-seal.key \
		-rest-endpoints /endpoints/rest.json -simulated >/work/td-agent-$n.log 2>&1 &"
	echo "td-agent started, log data/work/td-agent-$n.log"
}

# nth NAME prints the next free log number of NAME under /work/e2e.
nth() { echo $(($(run sh -c "ls /work/e2e/$1-*.log 2>/dev/null | wc -l") + 1)); }

controller() {
	if running /mftiko/mftiko-controller; then
		echo "a controller is running" >&2
		return 1
	fi
	local n
	n=$(nth controller)
	run sh -c "$(dsn controller) nohup /mftiko/mftiko-controller -in /deployment.json >/work/e2e/controller-$n.log 2>&1 &"
	echo "controller started, log data/work/e2e/controller-$n.log"
}

sts_agent() {
	local inst=$1 n account
	if running "/mftiko/mftiko-sts-agent -instance $inst "; then
		echo "an sts-agent $inst is running" >&2
		return 1
	fi
	n=$(nth "$inst")
	account=$(sed -n 's/.*"account": "\(A[A-Z0-9]*\)".*/\1/p' "$here/data/nats/manifest.json")
	# Both agents share the runner's network, so each has its own log port; the API replicas are in the
	# same container. Output rotates at 64 KiB, keeping 3 files, so cli logs can see a rotation (E14-D023).
	port=$((7441 + ${inst#sts}))
	run sh -c "mkdir -p /var/sts/$inst && $(dsn "$inst") nohup /mftiko/mftiko-sts-agent -instance $inst -topology /deployment.json \
		-work-dir /var/sts/$inst -data /var/sts/$inst/data -shim /mftiko/mftiko-shim -plain-http-hosts=registry:5000 \
		-nats-account $account -nats-signing-key /nats/keys/mftiko-signing.nk \
		-log-listen 127.0.0.1:$port -log-advertise 127.0.0.1:$port -log-token-sha256 \$(cat /work/e2e/log-token.sha256) \
		-log-max-bytes 65536 -log-keep 3 >/work/e2e/$inst-$n.log 2>&1 &"
	echo "sts-agent $inst started, log data/work/e2e/$inst-$n.log"
}

api_port() { case $1 in a) echo 8080 ;; b) echo 8081 ;; *) echo "api a|b" >&2 && return 1 ;; esac; }

api() {
	local r=$1 port n
	port=$(api_port "$r")
	if running "/mftiko/mftiko-api -in /deployment.json -config /work/e2e/api-$r.json"; then
		echo "API replica $r is running" >&2
		return 1
	fi
	n=$(nth "api-$r")
	run sh -c "MFTIKO_ACCOUNT_KEYS=\$(cat /work/e2e/account-keys) MFTIKO_POSTGRES_DSN=\$DATABASE_URL nohup /mftiko/mftiko-api \
		-in /deployment.json -config /work/e2e/api-$r.json -web /web/build -log-token /work/e2e/log-token \
		>/work/e2e/api-$r-$n.log 2>&1 &"
	run sh -c "i=0; until wget -q -O /dev/null http://127.0.0.1:$port/readyz 2>/dev/null; do i=\$((i+1)); [ \$i -lt 60 ] || exit 1; sleep 0.5; done"
	echo "API replica $r ready on :$port, log data/work/e2e/api-$r-$n.log"
}

stop_api() {
	run sh -c "kill -TERM \$(pgrep -f '^/mftiko/mftiko-api -in /deployment.json -config /work/e2e/api-$1.json')"
	echo "SIGTERM sent to API replica $1"
}

e2e_up() {
	up
	(cd "$repo" && make web)
	run sh -c 'mkdir -p /work/e2e && /mftiko/mftiko-pack -bin /mftiko/examples/hello -name hello \
		-repo registry:5000/strategies/hello -tag accept -plain-http &&
		/mftiko/mftiko-pack -bin /mftiko/examples/chatter -name chatter \
		-repo registry:5000/strategies/chatter -tag accept -plain-http &&
		/mftiko/mftiko-pack -bin /mftiko/examples/pmsprobe -name pmsprobe \
		-repo registry:5000/strategies/pmsprobe -tag accept -plain-http'
	td_up
	e2etool setup
	# Who the console smoke signs in as (E26-D001).
	run sh -c '/mftiko/mftiko-user set accept </work/e2e/password'
	running /mftiko/mftiko-md-agent || agent
	running /mftiko/mftiko-td-agent || td_agent
	running /mftiko/mftiko-controller || controller
	running "/mftiko/mftiko-sts-agent -instance sts1 " || sts_agent sts1
	running "/mftiko/mftiko-sts-agent -instance sts2 " || sts_agent sts2
	# make web replaced web/build, which a running replica still holds open: restart them.
	for r in a b; do
		if running "/mftiko/mftiko-api -in /deployment.json -config /work/e2e/api-$r.json"; then
			stop_api "$r"
			run sh -c "while pgrep -f '^/mftiko/mftiko-api -in /deployment.json -config /work/e2e/api-$r.json' >/dev/null; do sleep 0.2; done"
		fi
		api "$r"
	done
	echo "console: http://127.0.0.1:${ACCEPT_API_PORT:-18080}/  user accept, password in data/work/e2e/password; token for the CLI: data/work/e2e/token"
}

# e2e_all runs every flow in order and stops at the first that fails. The controller and Postgres
# are stopped and started here, between the steps of absent and store.
e2e_all() {
	e2etool main
	e2etool ticker
	e2etool invalid
	e2etool replicas
	e2etool cli main
	e2etool cli faults
	e2etool cli inputs
	e2etool cli logs
	run sh -c 'kill -TERM $(pgrep -f "^/mftiko/mftiko-controller")'
	echo "SIGTERM sent to the controller"
	e2etool absent create
	controller
	e2etool absent resume
	e2etool store before
	e2etool cli store before
	"${compose[@]}" stop postgres
	e2etool store down
	e2etool cli store down
	"${compose[@]}" up -d --wait postgres
	# The outage outlasts the leases, so the agents and the controller exit (E13-D015) and systemd
	# would restart them; here, start each again once it is gone. Their workers keep running.
	sleep 15
	running /mftiko/mftiko-md-agent || agent
	running /mftiko/mftiko-td-agent || td_agent
	running /mftiko/mftiko-controller || controller
	running "/mftiko/mftiko-sts-agent -instance sts1 " || sts_agent sts1
	running "/mftiko/mftiko-sts-agent -instance sts2 " || sts_agent sts2
	e2etool store up
	e2etool cli store up
	echo "e2e: every flow passed"
}

# sym_grpc is the SYM gRPC smoke (E22-08, #555). grpcurl runs in a container of its own, so the
# calls cross the compose network as an outside client's would. Every RPC goes through the contract's
# protos, not reflection, so "no token" is refused by SymService itself. WatchChanges is opened on
# the venue, a refresh through NATS commits a new revision of the ticker's table, and the stream
# must hear a changed for it.
sym_grpc() {
	local addr=runner:7450 token category exch uid out watch pid i
	token=$(tr -d '\n' <"$here/data/work/sym/token")
	category=${ticker#*_}
	category=${category%%_*}
	g() { "${compose[@]}" run --rm -T grpcurl -plaintext "$@"; }
	authed() { g -H "authorization: Bearer $token" -import-path /proto -proto mftiko/sym/v1/service.proto "$@"; }
	fail() {
		echo "sym-grpc: $*" >&2
		return 1
	}
	call() { authed -d "$2" "$addr" "mftiko.sym.v1.SymService/$1"; }

	out=$(g -H "authorization: Bearer $token" "$addr" list) || fail "reflection list: $out"
	grep -qx mftiko.sym.v1.SymService <<<"$out" || fail "reflection does not list SymService: $out"
	out=$(g -H "authorization: Bearer $token" "$addr" grpc.health.v1.Health/Check) || fail "health: $out"
	grep -q SERVING <<<"$out" || fail "health: $out"
	echo "ok reflection and health"

	out=$(call Get "{\"universal_ticker\":\"$ticker\"}") || fail "Get: $out"
	uid=$(sed -nE 's/^ *"uid": ([0-9]+),?$/\1/p' <<<"$out")
	exch=$(sed -nE 's/^ *"exch(T|_t)icker": "([^"]*)",?$/\2/p' <<<"$out")
	[ -n "$uid" ] && [ -n "$exch" ] || fail "Get $ticker has no uid or exch ticker: $out"
	echo "ok Get $ticker uid $uid exch $exch"
	out=$(call GetByUid "{\"uid\":$uid}") || fail "GetByUid: $out"
	grep -q "\"$ticker\"" <<<"$out" || fail "GetByUid $uid is not $ticker: $out"
	echo "ok GetByUid $uid"
	out=$(call Reverse "{\"venue\":\"$venue\",\"category\":\"$category\",\"exch_ticker\":\"$exch\"}") || fail "Reverse: $out"
	grep -qE "\"uid\": $uid,?$" <<<"$out" || fail "Reverse $exch is not uid $uid: $out"
	echo "ok Reverse $venue $category $exch"
	out=$(call List "{\"venue\":\"$venue\",\"category\":\"$category\",\"limit\":2}") || fail "List: $out"
	[ "$(grep -cE '"universal(T|_t)icker"' <<<"$out")" = 2 ] || fail "List limit 2 is not two rows: $out"
	echo "ok List $venue $category limit 2"
	out=$(call Revisions '{}') || fail "Revisions: $out"
	grep -q "\"$venue\"" <<<"$out" || fail "Revisions has no $venue: $out"
	echo "ok Revisions"

	# A missing token and a wrong one: Unauthenticated, on the RPC and on reflection.
	out=$(g -import-path /proto -proto mftiko/sym/v1/service.proto -d "{\"universal_ticker\":\"$ticker\"}" \
		"$addr" mftiko.sym.v1.SymService/Get 2>&1) && fail "Get without a token succeeded: $out"
	grep -q Unauthenticated <<<"$out" || fail "Get without a token: $out"
	out=$(g -H "authorization: Bearer wrong-$token" -import-path /proto -proto mftiko/sym/v1/service.proto \
		-d "{\"universal_ticker\":\"$ticker\"}" "$addr" mftiko.sym.v1.SymService/Get 2>&1) && fail "Get with a wrong token succeeded: $out"
	grep -q Unauthenticated <<<"$out" || fail "Get with a wrong token: $out"
	out=$(g "$addr" list 2>&1) && fail "reflection without a token succeeded: $out"
	grep -q Unauthenticated <<<"$out" || fail "reflection without a token: $out"
	echo "ok no token and a wrong token are Unauthenticated"

	# WatchChanges: the snapshot first, then a changed once the refresh commits. -max-time ends the
	# stream; its DeadlineExceeded is expected.
	watch=$here/data/work/sym/watch.out
	: >"$watch"
	authed -max-time 30 -d "{\"venue\":\"$venue\"}" "$addr" mftiko.sym.v1.SymService/WatchChanges >"$watch" 2>&1 &
	pid=$!
	for i in $(seq 60); do
		grep -q '"snapshot"' "$watch" && break
		sleep 0.5
	done
	grep -q '"snapshot"' "$watch" || fail "WatchChanges sent no snapshot: $(cat "$watch")"
	# A refresh that finds nothing new commits no revision. Mark the ticker UNKNOWN behind SYM's back
	# (this touches no revision, so it notifies nothing); the refresh writes the venue's status back
	# and commits the next revision of that table.
	"${compose[@]}" exec -T postgres psql -U mftiko -d mftiko -qc \
		"UPDATE symbol_active SET status = 'UNKNOWN' WHERE universal_ticker = '$ticker'"
	tool refresh -venue "$venue"
	for i in $(seq 60); do
		grep -q '"changed"' "$watch" && break
		sleep 0.5
	done
	grep -q '"changed"' "$watch" || fail "WatchChanges heard no changed: $(cat "$watch")"
	wait "$pid" || true
	grep -A4 '"changed"' "$watch" | grep -q "\"$category\"" || fail "WatchChanges: no changed for $venue $category: $(cat "$watch")"
	echo "ok WatchChanges: snapshot, then changed (data/work/sym/watch.out)"
	echo "sym-grpc: every check passed"
}

# pms is the PMS acceptance (E21-09, #521). It retires sts2 for good: run it last, and e2e-up on a
# fresh stack (down first) before the region flows again.
pms() {
	e2etool pms before
	run sh -c "kill -TERM \$(pgrep -f '^/mftiko/mftiko-sts-agent -instance sts2 ')"
	run sh -c "while pgrep -f '^/mftiko/mftiko-sts-agent -instance sts2 ' >/dev/null; do sleep 0.2; done"
	echo "sts-agent sts2 stopped"
	e2etool pms retire
	e2etool pms check
}

case "${1:-}" in
up) up ;;
agent) agent ;;
stop-agent) run sh -c 'kill -TERM $(pgrep -f "^/mftiko/mftiko-md-agent")' && echo "SIGTERM sent to md-agent" ;;
bg)
	name=$2
	shift 2
	run sh -c "nohup /mftiko/mftiko-md-accept $* >/work/$name.log 2>&1 & echo \$! >/work/$name.pid"
	echo "started, log data/work/$name.log"
	;;
stop)
	# Wait for it to finish, then fail as it failed: watch reports gaps on its way out.
	run sh -c "pid=\$(cat /work/$2.pid) && kill -INT \$pid; while kill -0 \$pid 2>/dev/null; do sleep 0.2; done; rm /work/$2.pid"
	tail -n 3 "$here/data/work/$2.log"
	! grep -Eq "^mftiko-(md|td)-accept .*:" "$here/data/work/$2.log"
	;;
td-up) td_up ;;
td-agent) td_agent ;;
stop-td-agent) run sh -c 'kill -TERM $(pgrep -f "^/mftiko/mftiko-td-agent")' && echo "SIGTERM sent to td-agent" ;;
td)
	shift
	tdtool "$@"
	;;
td-bg)
	name=$2
	shift 2
	run sh -c "nohup /mftiko/mftiko-td-accept $1 -instance $td_inst ${*:2} >/work/$name.log 2>&1 & echo \$! >/work/$name.pid"
	echo "started, log data/work/$name.log"
	;;
e2e-up) e2e_up ;;
e2e)
	shift
	e2etool "$@"
	;;
e2e-all) e2e_all ;;
pms) pms ;;
sym-grpc) sym_grpc ;;
console-smoke)
	shift
	(cd "$repo/web" && npx playwright test "$@")
	;;
controller) controller ;;
stop-controller) run sh -c 'kill -TERM $(pgrep -f "^/mftiko/mftiko-controller")' && echo "SIGTERM sent to the controller" ;;
sts-agent) sts_agent "$2" ;;
stop-sts-agent) run sh -c "kill -TERM \$(pgrep -f '^/mftiko/mftiko-sts-agent -instance $2 ')" && echo "SIGTERM sent to sts-agent $2" ;;
api) api "$2" ;;
stop-api) stop_api "$2" ;;
ps) run ps -o pid,ppid,args ;;
sh) "${compose[@]}" exec runner sh ;;
down) "${compose[@]}" down -v ;;
"" | -h | --help) sed -n '2,47p' "$0" ;;
*) tool "$@" ;;
esac
