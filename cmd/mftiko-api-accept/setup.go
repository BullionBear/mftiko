package main

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"strings"

	"github.com/BullionBear/mftiko/internal/platform/sealbox"
)

// setup writes api-a.json and api-b.json (the replicas differ only in their port), the token, the cookie and account
// keys and the session-log token, which it keeps across runs.
func setup() error {
	out := flag.String("out", "/work/e2e", "directory for api-*.json and token")
	sealKey := flag.String("td-seal-key", "/work/td-seal.key", "td1's private key; the agent publishes its public half, and the API reads that from the store")
	registry := flag.String("registry", "registry:5000", "registry host:port for allow and plain HTTP")
	retention := flag.String("retention", "1m", "W5 retention; short, so main sees the spec deleted")
	flag.Parse()
	if _, err := sealbox.LoadKeyFile(*sealKey); err != nil {
		return err
	}
	if err := os.MkdirAll(*out, 0o700); err != nil {
		return err
	}
	token, err := ensureToken(filepath.Join(*out, "token"))
	if err != nil {
		return err
	}
	// Both replicas sign the console cookie with this key (E10-D009); accept.sh passes it in the environment.
	if _, err := ensureToken(filepath.Join(*out, "cookie-key")); err != nil {
		return err
	}
	// Both replicas encrypt account credentials with this ring (E21-D020); accept.sh passes it in the environment.
	if err := ensureAccountKeys(filepath.Join(*out, "account-keys")); err != nil {
		return err
	}
	// The session-log bearer (E14-D001): the replicas read log-token (-log-token), sts1 and sts2 get
	// only its SHA-256 (-log-token-sha256), as on a host.
	logToken, err := ensureToken(filepath.Join(*out, "log-token"))
	if err != nil {
		return err
	}
	logSum := sha256.Sum256([]byte(logToken))
	if err := os.WriteFile(filepath.Join(*out, "log-token.sha256"), []byte(hex.EncodeToString(logSum[:])+"\n"), 0o600); err != nil {
		return err
	}
	sum := sha256.Sum256([]byte(token))
	for _, r := range []struct{ name, listen string }{{"a", ":8080"}, {"b", ":8081"}} {
		// allow covers data/ as well: uploaded inputs and state_out live there, and inputs are checked
		// against allow too (E15-D007).
		conf := map[string]any{
			"users":             []any{map[string]string{"name": userName, "token_sha256": hex.EncodeToString(sum[:])}},
			"allow":             []string{strings.TrimRight(*registry, "/") + "/strategies/", strings.TrimRight(*registry, "/") + "/data/"},
			"plain_http_hosts":  []string{strings.TrimRight(*registry, "/")},
			"retention":         *retention,
			"unavailable_after": "5s",
			"listen":            r.listen,
		}
		if err := writeJSON(filepath.Join(*out, "api-"+r.name+".json"), conf, 0o600); err != nil {
			return err
		}
	}
	say("wrote %s: api-a.json, api-b.json, token, cookie-key, account-keys, log-token, log-token.sha256", *out)
	return nil
}

// ensureToken returns the secret in path, or makes one: 32 random bytes, base64 (E10-D055).
func ensureToken(path string) (string, error) {
	if b, err := os.ReadFile(path); err == nil {
		if t := strings.TrimSpace(string(b)); t != "" {
			return t, nil
		}
	}
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	t := base64.StdEncoding.EncodeToString(b)
	return t, os.WriteFile(path, []byte(t+"\n"), 0o600)
}

// ensureAccountKeys writes v1:<standard base64 of 32 bytes> when path is empty (E21-D020).
// An existing non-empty file is kept, so a second setup does not rotate the ring.
func ensureAccountKeys(path string) error {
	if b, err := os.ReadFile(path); err == nil && strings.TrimSpace(string(b)) != "" {
		return nil
	}
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return err
	}
	line := "v1:" + base64.StdEncoding.EncodeToString(raw) + "\n"
	return os.WriteFile(path, []byte(line), 0o600)
}

func writeJSON(path string, v any, mode os.FileMode) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), mode)
}
