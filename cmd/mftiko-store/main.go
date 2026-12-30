// Command mftiko-store is the operator's hand on the control plane's store, the cp schema of the deployment's Postgres
// (PROTOCOL §3, E25-D009, E25-D011, E25-D012). It connects as the owner of the schema.
//
//	mftiko-store [-database URL] status
//	mftiko-store [-database URL] get [-keys] KEY|PREFIX/
//	mftiko-store [-database URL] roles -in deploy.json [-apply -secrets DIR]
//	mftiko-store [-database URL] passwd -secrets DIR ROLE...
//	mftiko-store [-database URL] clean -in deploy.json INSTANCE
//	mftiko-store [-database URL] import [-apply] DUMP...
//	mftiko-store [-database URL] restored [-by N]
//	mftiko-store -version
//
// -database defaults to $DATABASE_URL, as for mftiko-migrate, whose migrations must have been applied.
//
// status prints the store's id and revision, and every instance's lease: its epoch and who holds it.
//
// get prints one key, or every key under a prefix that ends in "/", one JSON object a line, with the value as the
// message PROTOCOL §3.1 names. Sealed credentials are left out.
//
// roles prints the Postgres roles and permissions that follow from the deployment's instances. With -apply it makes the
// store's those: a role that is missing is created, with the password in DIR/<role>, which is generated first if there
// is none; an existing role keeps its password. Permissions that no longer follow are gone. Roles that no longer follow
// are printed and may do nothing; clean drops them. A retired instance gets no role.
//
// passwd gives roles that roles made another password, generated into DIR/<role>. Connections that are open stay; new
// ones need the new password, so give it to the server and restart that right after.
//
// clean deletes what a retired instance (PROTOCOL §3.7) wrote, and drops its role. Specs, demands, accounts, scopes and
// the retirement itself stay.
//
// import fills a new store from etcd (E25-D012). DUMP is what
//
//	etcdctl get --prefix /mftiko/v1/ -w json
//
// printed after the agents, the controller and the API had stopped, one per etcd. Without -apply it only checks and
// says what it would do. Revisions, versions and epochs are carried over, so workers that kept running are adopted.
//
// restored is for a database that was restored from a backup, before anything uses it: readers and shims remember higher
// revisions and epochs than the backup has. It moves both past them (E25-D011).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/BullionBear/mftiko/internal/platform/buildinfo"
	"github.com/BullionBear/mftiko/internal/platform/kv"
)

const timeout = time.Minute

const usageText = "usage: mftiko-store [-database URL] status|get|roles|passwd|clean|import|restored (-h after a command says more)"

type usageError struct{ error }

func usage(format string, args ...any) error { return usageError{fmt.Errorf(format, args...)} }

func main() {
	err := run(context.Background(), os.Args[1:], os.Stdin, os.Stdout)
	if err == nil {
		return
	}
	fmt.Fprintln(os.Stderr, "mftiko-store:", err)
	var u usageError
	if errors.As(err, &u) {
		os.Exit(2)
	}
	os.Exit(1)
}

// env is what a command gets. connect dials only when the command wants the store: roles and import can do without.
type env struct {
	in      io.Reader
	out     io.Writer
	connect func() (*pgx.Conn, error)
}

func (e env) printf(format string, args ...any) { fmt.Fprintf(e.out, format, args...) }

func run(ctx context.Context, args []string, stdin io.Reader, stdout io.Writer) error {
	fs := flag.NewFlagSet("mftiko-store", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	version := fs.Bool("version", false, "print the release and exit")
	database := fs.String("database", os.Getenv("DATABASE_URL"), "PostgreSQL URL of the schema's owner (default $DATABASE_URL)")
	if err := fs.Parse(args); err != nil {
		return usage("%v\n%s", err, usageText)
	}
	if *version {
		_, err := fmt.Fprintln(stdout, buildinfo.String())
		return err
	}
	if fs.NArg() == 0 {
		return usage("%s", usageText)
	}
	commands := map[string]func(context.Context, env, []string) error{
		"status": runStatus, "get": runGet, "roles": runRoles, "passwd": runPasswd, "clean": runClean, "import": runImport, "restored": runRestored,
	}
	cmd, ok := commands[fs.Arg(0)]
	if !ok {
		return usage("no command %q\n%s", fs.Arg(0), usageText)
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var conn *pgx.Conn
	defer func() {
		if conn != nil {
			conn.Close(context.WithoutCancel(ctx))
		}
	}()
	return cmd(ctx, env{in: stdin, out: stdout, connect: func() (_ *pgx.Conn, err error) {
		if strings.TrimSpace(*database) == "" {
			return nil, usage("database URL is empty (set -database or DATABASE_URL)")
		}
		cfg, err := pgx.ParseConfig(*database)
		if err != nil {
			return nil, kv.ErrBadDSN // pgx's own error can quote the URL, password and all
		}
		conn, err = pgx.ConnectConfig(ctx, cfg)
		return conn, err
	}}, fs.Args()[1:])
}

// flags parses a command's own flags and checks how many arguments are left. want < 0: at least one.
func flags(name, argsText string, want int, args []string, define func(fs *flag.FlagSet)) ([]string, error) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	var help strings.Builder
	fs.SetOutput(&help)
	define(fs)
	fs.Usage = func() {
		fmt.Fprintf(&help, "usage: mftiko-store [-database URL] %s %s\n", name, argsText)
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return nil, usage("%s", strings.TrimSpace(help.String()))
	}
	if n := fs.NArg(); (want >= 0 && n != want) || (want < 0 && n == 0) {
		fs.Usage()
		return nil, usage("%s", strings.TrimSpace(help.String()))
	}
	return fs.Args(), nil
}

func runStatus(ctx context.Context, e env, args []string) error {
	if _, err := flags("status", "", 0, args, func(*flag.FlagSet) {}); err != nil {
		return err
	}
	conn, err := e.connect()
	if err != nil {
		return err
	}
	st, err := kv.ReadStatus(ctx, conn)
	if err != nil {
		return err
	}
	e.printf("store %s\nrevision %d, %d keys\n", st.ID, st.Revision, st.Keys)
	for _, l := range st.Leases {
		switch {
		case l.Held:
			e.printf("%s: epoch %d, held by %s for %s more\n", l.Inst, l.Epoch, l.Who, l.Left.Round(time.Second))
		case l.Who != "":
			e.printf("%s: epoch %d, nobody (last %s)\n", l.Inst, l.Epoch, l.Who)
		default:
			e.printf("%s: epoch %d, nobody\n", l.Inst, l.Epoch)
		}
	}
	return nil
}

func runRestored(ctx context.Context, e env, args []string) error {
	by := int64(kv.RestoreMargin)
	if _, err := flags("restored", "[-by N]", 0, args, func(fs *flag.FlagSet) {
		fs.Int64Var(&by, "by", by, "how far to move the revision and the epochs: more than the writes since the backup")
	}); err != nil {
		return err
	}
	conn, err := e.connect()
	if err != nil {
		return err
	}
	rev, err := kv.Raise(ctx, conn, by)
	if err != nil {
		return err
	}
	e.printf("revision is now %d, every epoch is %d higher, every lease has ended\n", rev, by)
	return nil
}
