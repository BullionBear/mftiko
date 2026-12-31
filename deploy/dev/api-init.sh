#!/usr/bin/env bash
# Writes what the dev stack's mftiko-api reads into deploy/dev/data/api (gitignored), for `make dev-up`:
#
#   deployment.json   one region "dev" with controller, md1, td1 and sts1 (E13-D012)
#   api.json          the token "dev", the registry from compose, listen :8080 (E10-D023). No TD public key.
#   token             the static token "dev" (E26-D005), for the CLI, scripts and `make dev-alert-smoke`. People sign in
#                     to the console with a username and a password, which it asks for the first time (E26-D001).
#   account-keys      the AEAD ring for account credentials, passed as $MFTIKO_ACCOUNT_KEYS (E21-D020)
#   log-token         the session-log bearer the API sends to sts1 (E14-D001); -log-token
#   log-token.sha256  its SHA-256, which sts1 checks (-log-token-sha256)
#   td1-seal.key      td1's private key (mftiko-seal). make dev-up publishes its public half to the store,
#                     because this stack does not run td1 (E21-D057).
#   td1.pub           that public half, rewritten every run from the seal key.
#
# The tokens, the account keys and the seal key are made once and kept; the JSON files and the hash are
# rewritten every time. The stack runs the controller and sts1 (E15-10). Nothing runs md1 or td1: they
# are there so the console's forms have instances to name, and a session with feeds or accounts waits
# for them. deploy/accept runs those agents (README there).
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
out=$here/data/api
mkdir -p "$out"
chmod 700 "$out"

secret() {
	[ -s "$out/$1" ] && return
	(umask 077 && openssl rand -base64 32 >"$out/$1")
}
secret token
secret log-token
# v1 of 32 random bytes. openssl wraps at 64 columns; 32 bytes is one line, and tr drops the newline.
account_keys() {
	[ -s "$out/account-keys" ] && return
	(umask 077 && printf 'v1:%s\n' "$(openssl rand -base64 32 | tr -d '\n')" >"$out/account-keys")
}
account_keys
tr -d '\n' <"$out/log-token" | shasum -a 256 | cut -d' ' -f1 >"$out/log-token.sha256"

seal=(go run "$repo/cmd/mftiko-seal")
[ -s "$out/td1-seal.key" ] || (cd "$repo" && "${seal[@]}" keygen -key "$out/td1-seal.key" >/dev/null)
pub=$(cd "$repo" && "${seal[@]}" pubkey -key "$out/td1-seal.key")
printf '%s\n' "$pub" >"$out/td1.pub"
hash=$(tr -d '\n' <"$out/token" | shasum -a 256 | cut -d' ' -f1)

cat >"$out/deployment.json" <<EOF
{
  "instances": {"controller": "dev", "md1": "dev", "td1": "dev", "sts1": "dev"},
  "planes": {"md1": "md", "td1": "td", "sts1": "sts"}
}
EOF
(umask 077 && cat >"$out/api.json" <<EOF
{
  "users": [{"name": "dev", "token_sha256": "$hash"}],
  "allow": ["registry:5000"],
  "plain_http_hosts": ["registry:5000"],
  "listen": ":8080"
}
EOF
)
echo "dev API config in deploy/dev/data/api. Console: http://localhost:8080 (it asks you to make a user the first time). Token for the CLI: deploy/dev/data/api/token"
