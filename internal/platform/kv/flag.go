package kv

import (
	"flag"
	"os"
)

// EnvDSN is where a process finds the store, as its own role.
const EnvDSN = "MFTIKO_POSTGRES_DSN"

// DSNFlag adds -postgres-dsn to fs. Call what it returns after parsing: the flag's value, else $MFTIKO_POSTGRES_DSN. The
// variable is not the flag's default, which -h would print, password and all.
func DSNFlag(fs *flag.FlagSet) func() string {
	v := fs.String("postgres-dsn", "", "Postgres URL of the control plane's store, as this process's own role (default $"+EnvDSN+")")
	return func() string {
		if *v != "" {
			return *v
		}
		return os.Getenv(EnvDSN)
	}
}
