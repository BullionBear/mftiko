package conform

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"

	"github.com/BullionBear/mftiko/internal/platform/natsdev"
)

// NATS is an embedded server with the JWT accounts of a deployment.
type NATS struct {
	Dir      string // natsdev's directory
	Manifest natsdev.Manifest
	srv      *server.Server
	log      *violations
}

// StartNATS generates keys for opt and starts a server on a free port of 127.0.0.1.
func StartNATS(opt natsdev.Options) (*NATS, error) {
	dir, err := os.MkdirTemp("", "mftiko-conform-")
	if err != nil {
		return nil, err
	}
	n := &NATS{Dir: dir, log: &violations{}}
	if err := n.start(opt); err != nil {
		n.Close()
		return nil, fmt.Errorf("conformance: nats: %w", err)
	}
	return n, nil
}

func (n *NATS) start(opt natsdev.Options) error {
	if err := natsdev.Generate(n.Dir, opt); err != nil {
		return err
	}
	lay, err := natsdev.Load(n.Dir)
	if err != nil {
		return err
	}
	n.Manifest = lay.Manifest
	conf, err := natsdev.FormatServerConfig(natsdev.ServerConfig{
		OperatorFile: filepath.Join(n.Dir, "operator.jwt"), SystemAccount: lay.Manifest.System,
		ResolverDir: filepath.Join(n.Dir, "resolver"), Host: "127.0.0.1", Port: -1, ServerName: "conform",
	})
	if err != nil {
		return err
	}
	path := filepath.Join(n.Dir, "nats-server.conf")
	if err := os.WriteFile(path, []byte(conf), 0o644); err != nil {
		return err
	}
	opts, err := server.ProcessConfigFile(path)
	if err != nil {
		return err
	}
	opts.NoSigs = true
	srv, err := server.NewServer(opts)
	if err != nil {
		return err
	}
	srv.SetLogger(n.log, false, false)
	n.srv = srv
	srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		return errors.New("the server did not accept connections")
	}
	return nil
}

// URL is where clients connect.
func (n *NATS) URL() string { return n.srv.ClientURL() }

// File is a path of the manifest, made absolute.
func (n *NATS) File(rel string) string { return filepath.Join(n.Dir, filepath.FromSlash(rel)) }

// Client connects as a user of its own that may only publish to pubs and subscribe to subs, as a session does.
func (n *NATS) Client(name string, pubs, subs []string) (*nats.Conn, error) {
	signer, err := natsdev.LoadSigner(n.Manifest.Account, n.File(n.Manifest.SigningKeyFile))
	if err != nil {
		return nil, err
	}
	user, err := nkeys.CreateUser()
	if err != nil {
		return nil, err
	}
	pub, err := user.PublicKey()
	if err != nil {
		return nil, err
	}
	seed, err := user.Seed()
	if err != nil {
		return nil, err
	}
	inbox := "_INBOX_" + name
	c := jwt.NewUserClaims(pub)
	c.Name, c.IssuerAccount = name, signer.AccountPublic()
	c.Pub.Allow, c.Sub.Allow = pubs, append([]string{inbox + ".>"}, subs...)
	token, err := c.Encode(signer.SigningKey())
	if err != nil {
		return nil, err
	}
	return nats.Connect(n.URL(), nats.UserJWTAndSeed(token, string(seed)), nats.CustomInboxPrefix(inbox), nats.Name(name))
}

// Violations are the publishes and subscriptions the server refused, from any client.
func (n *NATS) Violations() []string {
	n.log.mu.Lock()
	defer n.log.mu.Unlock()
	return append([]string(nil), n.log.lines...)
}

// Close stops the server and deletes its keys.
func (n *NATS) Close() {
	if n.srv != nil {
		n.srv.Shutdown()
		n.srv.WaitForShutdown()
	}
	os.RemoveAll(n.Dir)
}

// violations is a server.Logger that keeps permission violations.
type violations struct {
	mu    sync.Mutex
	lines []string
}

func (v *violations) keep(format string, args []any) {
	line := fmt.Sprintf(format, args...)
	if _, what, ok := strings.Cut(line, " - "); ok && strings.Contains(what, "Violation") {
		v.mu.Lock()
		v.lines = append(v.lines, what)
		v.mu.Unlock()
	}
}

func (v *violations) Noticef(string, ...any)            {}
func (v *violations) Debugf(string, ...any)             {}
func (v *violations) Tracef(string, ...any)             {}
func (v *violations) Warnf(format string, args ...any)  { v.keep(format, args) }
func (v *violations) Errorf(format string, args ...any) { v.keep(format, args) }
func (v *violations) Fatalf(format string, args ...any) { v.keep(format, args) }
