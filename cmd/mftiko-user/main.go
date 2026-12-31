// Command mftiko-user is the operator's hand on the accounts people sign in with (E26-D001), for what the console cannot
// do: reset a forgotten password, add another person, or make the first account before the API is up. It works on
// Postgres directly, as the owner of its tables.
//
//	mftiko-user [-database URL] list
//	mftiko-user [-database URL] set NAME
//	mftiko-user [-database URL] delete NAME
//	mftiko-user -version
//
// -database defaults to $DATABASE_URL, as for mftiko-migrate, whose migrations must have been applied.
//
// set gives NAME a password, creating the account if there is none. It asks twice at a terminal, and otherwise reads the
// first line of stdin. NAME is signed out everywhere; an API that is running notices within half a minute.
//
// delete removes the account, its sessions and its linked Google and Discord accounts. Once the last one is gone, the
// console offers to create the first again.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/BullionBear/mftiko/internal/api/users"
	"github.com/BullionBear/mftiko/internal/cli/tty"
	"github.com/BullionBear/mftiko/internal/platform/buildinfo"
	"github.com/BullionBear/mftiko/internal/platform/kv"
)

const timeout = 30 * time.Second

var errUsage = errors.New("usage: mftiko-user [-database URL] list | set NAME | delete NAME")

func main() {
	err := run(context.Background(), os.Args[1:], os.Stdin, os.Stdout, os.Stderr)
	if err == nil {
		return
	}
	fmt.Fprintln(os.Stderr, "mftiko-user:", err)
	if errors.Is(err, errUsage) {
		os.Exit(2)
	}
	os.Exit(1)
}

func run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("mftiko-user", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	version := fs.Bool("version", false, "print the release and exit")
	database := fs.String("database", os.Getenv("DATABASE_URL"), "PostgreSQL URL (default $DATABASE_URL)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return errUsage
		}
		return fmt.Errorf("%w\n%w", err, errUsage)
	}
	if *version {
		_, err := fmt.Fprintln(stdout, buildinfo.String())
		return err
	}
	command, name := fs.Arg(0), strings.TrimSpace(fs.Arg(1))
	switch {
	case command == "list" && fs.NArg() == 1:
	case (command == "set" || command == "delete") && fs.NArg() == 2 && name != "":
	default:
		return errUsage
	}
	if strings.TrimSpace(*database) == "" {
		return fmt.Errorf("the database URL is empty (set -database or DATABASE_URL)\n%w", errUsage)
	}
	cfg, err := pgx.ParseConfig(*database)
	if err != nil {
		return kv.ErrBadDSN // pgx's own error can quote the URL, password and all
	}
	var password string
	if command == "set" {
		if password, err = askPassword(name, stdin, stderr); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer conn.Close(context.WithoutCancel(ctx))

	switch command {
	case "set":
		stored, created, err := users.Set(ctx, conn, name, password, time.Now())
		if err != nil {
			return err
		}
		if created {
			fmt.Fprintf(stdout, "created %s\n", stored)
		} else {
			fmt.Fprintf(stdout, "%s has a new password and is signed out everywhere\n", stored)
		}
	case "delete":
		if err := users.Delete(ctx, conn, name); errors.Is(err, users.ErrNotFound) {
			return fmt.Errorf("no account %q", name)
		} else if err != nil {
			return err
		}
		fmt.Fprintf(stdout, "deleted %s\n", name)
	case "list":
		all, err := users.List(ctx, conn)
		if err != nil {
			return err
		}
		w := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintln(w, "NAME\tCREATED\tPASSWORD SET\tLINKED")
		for _, u := range all {
			fmt.Fprintf(w, "%s\t%s\t%s\t%s\n", u.Name, u.CreatedAt.Local().Format(time.RFC3339), u.PasswordAt.Local().Format(time.RFC3339),
				strings.Join(u.Linked, ", "))
		}
		return w.Flush()
	}
	return nil
}

func askPassword(name string, stdin io.Reader, stderr io.Writer) (string, error) {
	password, err := tty.Prompt(stdin, stderr, "New password for "+name+": ", true)
	if err != nil || !tty.IsTerminal(stdin) {
		return password, err
	}
	again, err := tty.Prompt(stdin, stderr, "Again: ", true)
	if err == nil && again != password {
		err = errors.New("the two passwords are not the same")
	}
	return password, err
}
