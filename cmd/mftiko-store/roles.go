package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/BullionBear/mftiko/internal/platform/kv"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

type deployment struct {
	state.Topology
	Planes map[string]state.Plane `json:"planes"`
}

func readDeployment(path string, stdin io.Reader) (deployment, error) {
	r := stdin
	if path != "-" {
		f, err := os.Open(path)
		if err != nil {
			return deployment{}, err
		}
		defer f.Close()
		r = f
	}
	var d deployment
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&d); err != nil {
		return deployment{}, fmt.Errorf("read deployment: %w", err)
	}
	return d, nil
}

func runRoles(ctx context.Context, e env, args []string) error {
	var in, secrets string
	var apply bool
	if _, err := flags("roles", "-in deploy.json [-apply -secrets DIR]", 0, args, func(fs *flag.FlagSet) {
		fs.StringVar(&in, "in", "-", "deployment JSON; - for stdin")
		fs.BoolVar(&apply, "apply", false, "make the store's roles and permissions these")
		fs.StringVar(&secrets, "secrets", "", "with -apply, the directory of password files, one per role")
	}); err != nil {
		return err
	}
	d, err := readDeployment(in, e.in)
	if err != nil {
		return err
	}
	roles, err := state.StoreRoles(d.Topology, d.Planes)
	if err != nil {
		return err
	}
	if !apply {
		enc := json.NewEncoder(e.out)
		enc.SetIndent("", "  ")
		return enc.Encode(roles)
	}
	if secrets == "" {
		return usage("-secrets is required with -apply")
	}
	if fi, err := os.Stat(secrets); err != nil {
		return err
	} else if !fi.IsDir() {
		return fmt.Errorf("%s is not a directory", secrets)
	}
	conn, err := e.connect()
	if err != nil {
		return err
	}
	// A retired instance never comes back under its name (PROTOCOL §3.7), though it stays in the deployment.
	retired, err := retiredInstances(ctx, conn)
	if err != nil {
		return err
	}
	roles = slices.DeleteFunc(roles, func(r kv.Role) bool { return slices.Contains(retired, r.Name) })

	files := map[string]string{} // role -> what to say of its password
	changes, err := kv.ApplyRoles(ctx, conn, roles, func(name string) (string, error) {
		pw, made, err := ensureSecret(secrets, name)
		files[name] = "from"
		if made {
			files[name] = "generated into"
		}
		return pw, err
	})
	if err != nil {
		return err
	}
	for _, ch := range changes {
		switch {
		case ch.Created:
			e.printf("created %s, password %s %s\n", ch.Name, files[ch.Name], filepath.Join(secrets, ch.Name))
		case ch.Extra && slices.Contains(retired, ch.Name):
			e.printf("%s is retired: it may do nothing now; clean drops it\n", ch.Name)
		case ch.Extra:
			e.printf("%s is not in the deployment: it may do nothing now\n", ch.Name)
		}
	}
	return nil
}

func retiredInstances(ctx context.Context, conn *pgx.Conn) ([]string, error) {
	kvs, err := read(ctx, conn, state.RetiredPrefix)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, k := range kvs {
		if inst, ok := state.RetiredInstance(k.Key); ok {
			out = append(out, inst)
		}
	}
	return out, nil
}

// ensureSecret is the password in dir/name, or a new one written there (0600) if the file does not exist: 32 random
// bytes, base64url without padding, which needs no escaping in a URL or an EnvironmentFile.
func ensureSecret(dir, name string) (pw string, made bool, err error) {
	path := filepath.Join(dir, name)
	b, err := os.ReadFile(path)
	if err == nil {
		if pw = strings.TrimSpace(string(b)); pw == "" {
			return "", false, fmt.Errorf("%s is empty", path)
		}
		return pw, false, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return "", false, err
	}
	pw, err = newSecret(path)
	return pw, true, err
}

// newSecret writes a new password to path, which must not exist.
func newSecret(path string) (string, error) {
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	pw := base64.RawURLEncoding.EncodeToString(raw)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return "", err
	}
	if _, err := f.WriteString(pw + "\n"); err != nil {
		f.Close()
		return "", err
	}
	return pw, f.Close()
}

func runPasswd(ctx context.Context, e env, args []string) error {
	var secrets string
	names, err := flags("passwd", "-secrets DIR ROLE...", -1, args, func(fs *flag.FlagSet) {
		fs.StringVar(&secrets, "secrets", "", "the directory of password files, one per role")
	})
	if err != nil {
		return err
	}
	if secrets == "" {
		return usage("-secrets is required")
	}
	for _, name := range names {
		if _, err := os.Stat(filepath.Join(secrets, name)); err != nil {
			return fmt.Errorf("%w: %s is no role that roles -apply made with this directory", err, name)
		}
	}
	conn, err := e.connect()
	if err != nil {
		return err
	}
	for _, name := range names {
		path := filepath.Join(secrets, name)
		pw, err := newSecret(path + ".new") // it stays when a step below fails: the role may have it already
		if err != nil {
			return err
		}
		if err := kv.SetPassword(ctx, conn, name, pw); err != nil {
			return err
		}
		if err := os.Rename(path+".new", path); err != nil {
			return err
		}
		e.printf("%s has a new password, in %s\n", name, path)
	}
	return nil
}

func runClean(ctx context.Context, e env, args []string) error {
	var in string
	rest, err := flags("clean", "-in deploy.json INSTANCE", 1, args, func(fs *flag.FlagSet) {
		fs.StringVar(&in, "in", "-", "deployment JSON; - for stdin")
	})
	if err != nil {
		return err
	}
	inst := rest[0]
	d, err := readDeployment(in, e.in)
	if err != nil {
		return err
	}
	prefixes := state.RetireCleanTargets(d.Planes[inst], inst)
	if len(prefixes) == 0 {
		return fmt.Errorf("instance %q is not an sts, md or td agent of the deployment", inst)
	}
	conn, err := e.connect()
	if err != nil {
		return err
	}
	var ops []kv.Op
	for _, p := range prefixes {
		ops = append(ops, kv.OpDelete(p, kv.WithPrefix()))
	}
	resp, err := kv.Txn{
		If: []kv.Cmp{
			kv.Compare(kv.Version(state.RetiredKey(inst)), "!=", 0),
			kv.Compare(kv.Version(state.AgentKey(d.Planes[inst], inst)), "=", 0),
		},
		Then: ops,
		Else: []kv.Op{kv.OpGet(state.RetiredKey(inst))},
	}.In(ctx, conn)
	if err != nil {
		return err
	}
	switch {
	case resp.Succeeded:
	case len(resp.Kvs(0)) == 0:
		return fmt.Errorf("instance %s is not retired (mftiko instance retire %s)", inst, inst)
	default:
		return fmt.Errorf("instance %s is retired, but its agent still runs: stop it first", inst)
	}
	if err := kv.DropRole(ctx, conn, inst); err != nil {
		return err
	}
	e.printf("cleaned %s and dropped its role\n", inst)
	return nil
}
