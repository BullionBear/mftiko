package api

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/BullionBear/mftiko/internal/platform/accountkey"
	"github.com/BullionBear/mftiko/internal/platform/artifact"
)

func tokenHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// testAccountKeys is v1 of 32 bytes of 0x11 (E21-03a). Tests use repeated bytes on purpose.
const testAccountKeys = "v1:ERERERERERERERERERERERERERERERERERERERERERE="

func testInput(t *testing.T) Input {
	t.Helper()
	return Input{
		AccountKeys: testAccountKeys,
		PostgresDSN: "postgres://mftiko@127.0.0.1:1/mftiko?sslmode=disable",
	}
}

func deployDoc(instances, planes map[string]string) string {
	var b strings.Builder
	b.WriteString(`{"instances":{`)
	first := true
	for inst, region := range instances {
		if !first {
			b.WriteByte(',')
		}
		first = false
		b.WriteString(`"` + inst + `":"` + region + `"`)
	}
	b.WriteString(`},"planes":{`)
	first = true
	for inst, plane := range planes {
		if !first {
			b.WriteByte(',')
		}
		first = false
		b.WriteString(`"` + inst + `":"` + plane + `"`)
	}
	b.WriteString(`}}`)
	return b.String()
}

func goodDeploy() string {
	return deployDoc(
		map[string]string{"controller": "tw", "td-tw-1": "tw"},
		map[string]string{"td-tw-1": "td"},
	)
}

func goodConfig() string {
	return `{
		"users": [{"name": "yi", "token_sha256": "` + tokenHash("yi-token") + `"}],
		"allow": ["*"]
	}`
}

func loadWithin(t *testing.T, deploy, conf string, in Input) Config {
	t.Helper()
	type result struct {
		cfg Config
		err error
	}
	ch := make(chan result, 1)
	go func() {
		cfg, err := Load(strings.NewReader(deploy), strings.NewReader(conf), in)
		ch <- result{cfg, err}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatal(r.err)
		}
		return r.cfg
	case <-time.After(2 * time.Second):
		t.Fatal("Load blocked; it must not dial Postgres")
	}
	return Config{}
}

func TestLoadDefaults(t *testing.T) {
	cfg := loadWithin(t, goodDeploy(), goodConfig(), testInput(t))
	if cfg.Retention != DefaultRetention || cfg.UnavailableAfter != DefaultUnavailableAfter ||
		cfg.Listen != DefaultListen || cfg.ShutdownTimeout != DefaultShutdownTimeout ||
		cfg.TDReplicaGrace != DefaultTDReplicaGrace {
		t.Fatalf("retention %s unavailable %s listen %s shutdown %s grace %s",
			cfg.Retention, cfg.UnavailableAfter, cfg.Listen, cfg.ShutdownTimeout, cfg.TDReplicaGrace)
	}
	if tdDefaultLinger != 5*time.Second || DefaultTDReplicaGrace != 2*tdDefaultLinger {
		t.Fatalf("linger %s grace %s", tdDefaultLinger, DefaultTDReplicaGrace)
	}
	if cfg.Topology.Instances["controller"] != "tw" || cfg.Planes["td-tw-1"] != "td" {
		t.Fatalf("topology %+v planes %+v", cfg.Topology, cfg.Planes)
	}
	sum := sha256.Sum256([]byte("yi-token"))
	if len(cfg.Users) != 1 || cfg.Users[0].Name != "yi" || cfg.Users[0].Token != sum {
		t.Fatalf("users %+v", cfg.Users)
	}
	if len(cfg.Allow) != 1 || cfg.Allow[0] != "*" {
		t.Fatalf("allow %+v", cfg.Allow)
	}
	if cfg.AccountKeys.Current() != 1 {
		t.Fatal("secrets were not copied")
	}
	if cfg.LogToken != "" {
		t.Fatal("log token must stay empty when unset")
	}
	if cfg.MaxInputBytes != artifact.DefaultMaxBytes {
		t.Fatalf("max input bytes %d", cfg.MaxInputBytes)
	}
	set := loadWithin(t, goodDeploy(), `{"max_input_bytes": 4096}`, testInput(t))
	if set.MaxInputBytes != 4096 {
		t.Fatalf("max input bytes %d, want 4096", set.MaxInputBytes)
	}
}

func TestLoadCopiesLogToken(t *testing.T) {
	in := testInput(t)
	in.LogToken = strings.Repeat("a", 32)
	cfg := loadWithin(t, goodDeploy(), goodConfig(), in)
	if cfg.LogToken != in.LogToken {
		t.Fatalf("log token len %d", len(cfg.LogToken))
	}
}

func TestZeroDurationIsDefault(t *testing.T) {
	conf := `{
		"retention": "0",
		"unavailable_after": "0s",
		"shutdown_timeout": "0",
		"td_replica_grace": "0"
	}`
	cfg := loadWithin(t, goodDeploy(), conf, testInput(t))
	if cfg.Retention != DefaultRetention || cfg.UnavailableAfter != DefaultUnavailableAfter ||
		cfg.ShutdownTimeout != DefaultShutdownTimeout || cfg.Listen != DefaultListen ||
		cfg.TDReplicaGrace != DefaultTDReplicaGrace {
		t.Fatalf("%s %s %s %s %s", cfg.Retention, cfg.UnavailableAfter, cfg.ShutdownTimeout, cfg.Listen, cfg.TDReplicaGrace)
	}
}

func TestExplicitDurationsAndListen(t *testing.T) {
	conf := `{
		"retention": "1h",
		"unavailable_after": "1s",
		"shutdown_timeout": "1s",
		"td_replica_grace": "4s",
		"listen": "127.0.0.1:9"
	}`
	cfg := loadWithin(t, goodDeploy(), conf, testInput(t))
	if cfg.Retention != time.Hour || cfg.UnavailableAfter != time.Second ||
		cfg.ShutdownTimeout != time.Second || cfg.TDReplicaGrace != 4*time.Second || cfg.Listen != "127.0.0.1:9" {
		t.Fatalf("%s %s %s %s %s", cfg.Retention, cfg.UnavailableAfter, cfg.ShutdownTimeout, cfg.TDReplicaGrace, cfg.Listen)
	}
}

func TestUppercaseTokenHash(t *testing.T) {
	sum := tokenHash("other")
	conf := `{
		"users": [{"name": "yi", "token_sha256": "` + strings.ToUpper(sum) + `"}]
	}`
	cfg := loadWithin(t, goodDeploy(), conf, testInput(t))
	want := sha256.Sum256([]byte("other"))
	if cfg.Users[0].Token != want {
		t.Fatal("uppercase hex was not accepted")
	}
}

func TestMinimumConfig(t *testing.T) {
	deploy := deployDoc(
		map[string]string{"controller": "tw"},
		map[string]string{},
	)
	cfg := loadWithin(t, deploy, `{}`, testInput(t))
	if len(cfg.Users) != 0 || len(cfg.Allow) != 0 {
		t.Fatalf("users %d allow %d", len(cfg.Users), len(cfg.Allow))
	}
}

func TestLoadRejects(t *testing.T) {
	deploy := goodDeploy()
	conf := goodConfig()
	hash := tokenHash("yi-token")
	cases := []struct {
		name, deploy, conf, want string
	}{
		{"unknown config field", deploy, `{"nope": 1}`, "unknown field"},
		{"unknown deployment field", `{"instances":{"controller":"tw"},"planes":{},"extra":1}`, conf, "unknown field"},
		{"a deployment of before E25", `{"endpoints":["http://127.0.0.1:1"],"instances":{"controller":"tw"},"planes":{}}`, conf, "unknown field"},
		{"not json", deploy, `{`, "read config"},
		{"extra value", deploy, conf + `{}`, "extra data"},
		{"negative retention", deploy, `{"retention": "-1s"}`, "negative duration"},
		{"negative grace", deploy, `{"td_replica_grace": "-1s"}`, "negative duration"},
		{"bad listen", deploy, `{"listen": "8080"}`, "listen:"},
		{"empty user", deploy, `{"users": [{"name": "", "token_sha256": "` + hash + `"}]}`, "user name is empty"},
		{"duplicate user", deploy, `{"users": [
			{"name": "yi", "token_sha256": "` + hash + `"},
			{"name": "yi", "token_sha256": "` + tokenHash("b") + `"}
		]}`, "duplicate user"},
		{"same token hash", deploy, `{"users": [
			{"name": "a", "token_sha256": "` + hash + `"},
			{"name": "b", "token_sha256": "` + strings.ToUpper(hash) + `"}
		]}`, "same token hash"},
		{"short token", deploy, `{"users": [{"name": "yi", "token_sha256": "abcd"}]}`, "64 hex"},
		{"empty allow", deploy, `{"allow": [""]}`, "invalid repository"},
		{"allow space", deploy, `{"allow": ["a b"]}`, "invalid repository"},
		{"duplicate allow", deploy, `{"allow": ["reg.example/a", "reg.example/a"]}`, "duplicate allow entry"},
		{"star mixed", deploy, `{"allow": ["*", "reg.example/a"]}`, "allow * must be the only entry"},
		{"allow tag", deploy, `{"allow": ["reg.example/a:v1"]}`, "invalid repository"},
		{"unknown registry", deploy, `{"registry": "reg.example"}`, "unknown field"},
		{"negative max input", deploy, `{"max_input_bytes": -1}`, "max_input_bytes"},
		{"td_keys object", deploy, `{"td_keys": {"td-tw-1": "not-a-key"}}`, errTDKeysRemoved},
		{"td_keys empty", deploy, `{"td_keys": {}}`, errTDKeysRemoved},
		{"td_keys null", deploy, `{"td_keys": null}`, errTDKeysRemoved},
		{"no controller", deployDoc(
			map[string]string{"md-tw-1": "tw"},
			map[string]string{"md-tw-1": "md"},
		), `{}`, "controller"},
		{"bad plane", deployDoc(
			map[string]string{"controller": "tw", "md-tw-1": "tw"},
			map[string]string{"md-tw-1": "nope"},
		), `{}`, "want sts, md or td"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(strings.NewReader(tc.deploy), strings.NewReader(tc.conf), testInput(t))
			if err == nil {
				t.Fatal("accepted")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q, want substring %q", err, tc.want)
			}
		})
	}
}

func TestPostgresDSN(t *testing.T) {
	in := testInput(t)
	const pass = "secretword"
	in.PostgresDSN = "postgres://mftiko:" + pass + "@127.0.0.1:5432/mftiko?sslmode=not-a-mode"
	_, err := Load(strings.NewReader(goodDeploy()), strings.NewReader(goodConfig()), in)
	if err == nil {
		t.Fatal("accepted an unparsable DSN")
	}
	if err.Error() != "postgres DSN is not a valid connection string" {
		t.Fatal(err)
	}
	if strings.Contains(err.Error(), pass) {
		t.Fatal(err)
	}

	in = testInput(t)
	in.PostgresDSN = ""
	_, err = Load(strings.NewReader(goodDeploy()), strings.NewReader(goodConfig()), in)
	if err == nil || !strings.Contains(err.Error(), "postgres DSN is required") {
		t.Fatal(err)
	}
}

func TestLoadOAuth(t *testing.T) {
	load := func(conf string, secrets map[string]string) (Config, error) {
		in := testInput(t)
		in.OAuthSecrets = secrets
		return Load(strings.NewReader(goodDeploy()), strings.NewReader(conf), in)
	}
	both := map[string]string{"google": "g-secret", "discord": "d-secret"}
	cfg, err := load(`{"public_url": "https://desk.example/", "oauth": {"discord": {"client_id": "d"}, "google": {"client_id": "g"}}}`, both)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PublicURL != "https://desk.example" || len(cfg.OAuth) != 2 || cfg.OAuth[0].id != "google" || cfg.OAuth[0].clientID != "g" ||
		cfg.OAuth[0].secret != "g-secret" || cfg.OAuth[1].id != "discord" {
		t.Fatalf("public_url %q, %d providers", cfg.PublicURL, len(cfg.OAuth))
	}
	// A secret without a provider is not an error: that is how one is switched off.
	if cfg, err := load(`{}`, both); err != nil || len(cfg.OAuth) != 0 {
		t.Fatalf("no provider: %v, %d", err, len(cfg.OAuth))
	}
	for _, ok := range []string{"http://localhost:8080", "http://127.0.0.1:8080", "http://[::1]"} {
		if _, err := load(`{"public_url": "`+ok+`"}`, nil); err != nil {
			t.Errorf("%s: %v", ok, err)
		}
	}
	const google = `"oauth": {"google": {"client_id": "g"}}`
	for _, tc := range []struct {
		conf    string
		secrets map[string]string
		want    string
	}{
		{`{"public_url": "https://desk.example", ` + google + `}`, nil, EnvGoogleSecret},
		{`{` + google + `}`, both, "public_url is required"},
		{`{"public_url": "https://desk.example", "oauth": {"google": {}}}`, both, "client_id is empty"},
		{`{"public_url": "https://desk.example", "oauth": {"github": {"client_id": "x"}}}`, both, `unknown provider "github"`},
		{`{"public_url": "http://10.0.0.5:8080", ` + google + `}`, both, "public_url must be"},
		{`{"public_url": "https://desk.example/console", ` + google + `}`, both, "public_url must be"},
		{`{"public_url": "desk.example", ` + google + `}`, both, "public_url must be"},
	} {
		if _, err := load(tc.conf, tc.secrets); err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "g-secret") {
			t.Errorf("%s: %v, want %q", tc.conf, err, tc.want)
		}
	}
}

func TestAccountKeys(t *testing.T) {
	deploy, conf := goodDeploy(), goodConfig()
	reject := func(name, keys, want, hidden string) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			in := testInput(t)
			in.AccountKeys = keys
			_, err := Load(strings.NewReader(deploy), strings.NewReader(conf), in)
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("error %v, want substring %q", err, want)
			}
			if hidden != "" && strings.Contains(err.Error(), hidden) {
				t.Fatalf("error quotes key material: %v", err)
			}
		})
	}
	reject("missing", "", "account keys are required", "")
	reject("blank", "  ", "account keys are required", "")
	bad := "v1:not-a-key-" + strings.Repeat("z", 24)
	reject("not base64", bad, "standard base64", "not-a-key")
	short := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x02}, 16))
	reject("short", "v1:"+short, "key is 16 bytes, want 32", short)
	reject("duplicate", "v1:"+base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x01}, 32))+",v1:"+base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x03}, 32)), "duplicate version 1", "AQEB")
	reject("zero", "v0:"+base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x01}, 32)), "want v<version>", "AQEB")

	in := testInput(t)
	in.AccountKeys = "v2:" + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x22}, 32)) + ",v1:" + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x11}, 32))
	cfg := loadWithin(t, deploy, conf, in)
	if cfg.AccountKeys.Current() != 2 {
		t.Fatalf("current %d", cfg.AccountKeys.Current())
	}
	got := cfg.AccountKeys.Versions()
	if len(got) != 2 || got[0] != 2 || got[1] != 1 {
		t.Fatalf("versions %v", got)
	}
	plain := bytes.Repeat([]byte{0x42}, 16)
	sealed, err := accountkey.Parse("v1:" + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x11}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	ct, err := sealed.Seal(7, "BinanceUM", plain)
	if err != nil {
		t.Fatal(err)
	}
	out, err := cfg.AccountKeys.Open(7, "BinanceUM", ct)
	if err != nil || string(out) != string(plain) {
		t.Fatalf("old key did not open: %v", err)
	}
}

func TestWebAndTLS(t *testing.T) {
	deploy, conf := goodDeploy(), goodConfig()
	dir := t.TempDir()
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	in := testInput(t)
	in.WebDir = file
	if _, err := Load(strings.NewReader(deploy), strings.NewReader(conf), in); err == nil || !strings.Contains(err.Error(), "not a directory") {
		t.Fatal(err)
	}
	in.WebDir = filepath.Join(dir, "missing")
	if _, err := Load(strings.NewReader(deploy), strings.NewReader(conf), in); err == nil || !strings.Contains(err.Error(), "-web:") {
		t.Fatal(err)
	}
	in.WebDir = dir
	if _, err := Load(strings.NewReader(deploy), strings.NewReader(conf), in); err != nil {
		t.Fatal(err)
	}

	in = testInput(t)
	in.TLSCert = file
	if _, err := Load(strings.NewReader(deploy), strings.NewReader(conf), in); err == nil || !strings.Contains(err.Error(), "must both be set") {
		t.Fatal(err)
	}
	in.TLSCert, in.TLSKey = file, dir
	if _, err := Load(strings.NewReader(deploy), strings.NewReader(conf), in); err == nil || !strings.Contains(err.Error(), "-tls-key:") {
		t.Fatal(err)
	}
	key := filepath.Join(dir, "key")
	if err := os.WriteFile(key, []byte("k"), 0o600); err != nil {
		t.Fatal(err)
	}
	in.TLSKey = key
	if _, err := Load(strings.NewReader(deploy), strings.NewReader(conf), in); err != nil {
		t.Fatal(err)
	}

	in = testInput(t)
	in.Mirror.Poll = -time.Millisecond
	if _, err := Load(strings.NewReader(deploy), strings.NewReader(conf), in); err == nil || !strings.Contains(err.Error(), "negative mirror option") {
		t.Fatal(err)
	}
}

func TestAllowList(t *testing.T) {
	deploy := goodDeploy()
	keys := ``
	reject := func(name, conf, want string) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			_, err := Load(strings.NewReader(deploy), strings.NewReader(conf), testInput(t))
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("error %v, want substring %q", err, want)
			}
		})
	}
	reject("dot segment", `{"allow":["reg.example/a/./b"]`+keys+`}`, "invalid repository")
	reject("dotdot segment", `{"allow":["reg.example/a/../b"]`+keys+`}`, "invalid repository")
	reject("empty segment", `{"allow":["reg.example/a//b"]`+keys+`}`, "invalid repository")
	reject("leading slash", `{"allow":["/a"]`+keys+`}`, "invalid repository")
	reject("trailing slash duplicate", `{"allow":["reg.example/a/","reg.example/a"]`+keys+`}`, "duplicate allow entry")

	cfg := loadWithin(t, deploy, `{"allow":["*"]`+keys+`}`, testInput(t))
	if len(cfg.Allow) != 1 || cfg.Allow[0] != "*" || cfg.Catalog == nil {
		t.Fatalf("star %+v catalog nil=%v", cfg.Allow, cfg.Catalog == nil)
	}
	cfg = loadWithin(t, deploy, `{"allow":["reg.example/mftiko/"]`+keys+`}`, testInput(t))
	if len(cfg.Allow) != 1 || cfg.Allow[0] != "reg.example/mftiko" {
		t.Fatalf("prefix %+v", cfg.Allow)
	}
	cfg = loadWithin(t, deploy, `{"allow":["reg.example","other.example/team"]`+keys+`}`, testInput(t))
	if len(cfg.Allow) != 2 || cfg.Allow[0] != "reg.example" || cfg.Allow[1] != "other.example/team" {
		t.Fatalf("hosts %+v", cfg.Allow)
	}
}

func TestRegistrySettings(t *testing.T) {
	deploy := goodDeploy()
	keys := ``
	reject := func(conf, want string) {
		t.Helper()
		_, err := Load(strings.NewReader(deploy), strings.NewReader(conf), testInput(t))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("error %v, want substring %q", err, want)
		}
	}
	reject(`{"plain_http":true`+keys+`}`, "unknown field")
	reject(`{"registry":"127.0.0.1:1"`+keys+`}`, "unknown field")
	reject(`{"plain_http_hosts":["http://127.0.0.1:5000"]`+keys+`}`, "host[:port]")
	reject(`{"plain_http_hosts":["127.0.0.1:5000/repo"]`+keys+`}`, "host[:port]")
	reject(`{"plain_http_hosts":["reg.example","reg.example"]`+keys+`}`, "duplicate plain http host")

	bad := filepath.Join(t.TempDir(), "bad.json")
	if err := os.WriteFile(bad, []byte(`{`), 0o600); err != nil {
		t.Fatal(err)
	}
	reject(`{"registry_creds":"`+bad+`"`+keys+`}`, "credentials")

	missing := t.TempDir() + "/missing.json"
	done := make(chan error, 1)
	go func() {
		conf := `{"registry_creds":"` + missing + `"` + keys + `}`
		_, err := Load(strings.NewReader(deploy), strings.NewReader(conf), testInput(t))
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "credentials") {
			t.Fatalf("missing credentials file: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Load blocked on a missing credentials file")
	}

	conf := `{"plain_http_hosts":["127.0.0.1:1"]` + keys + `}`
	cfg := loadWithin(t, deploy, conf, testInput(t))
	if cfg.Catalog == nil || cfg.Registry.Address != "" || len(cfg.Registry.PlainHTTPHosts) != 1 || cfg.Registry.PlainHTTPHosts[0] != "127.0.0.1:1" || cfg.Registry.Credentials != "" {
		t.Fatalf("registry %+v catalog nil=%v", cfg.Registry, cfg.Catalog == nil)
	}

	creds := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(creds, []byte(`{"auths":{}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	conf = `{"registry_creds":"` + creds + `"` + keys + `}`
	cfg = loadWithin(t, deploy, conf, testInput(t))
	if cfg.Catalog == nil || cfg.Registry.Credentials != creds || cfg.Registry.Address != "" {
		t.Fatalf("creds %q catalog nil=%v", cfg.Registry.Credentials, cfg.Catalog == nil)
	}
}
