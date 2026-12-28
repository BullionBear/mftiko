// Command mftiko-etcd-roles prints the etcd users and roles, derived from the deployment's instances (E1-08, PROTOCOL §3.2 W1), and with -apply applies them (E12-D049).
//
// -drop <inst> prints the etcdctl commands that remove that instance's user and role (E12-D035). It
// does not apply them, and it does not omit the instance from what -format prints.
//
// The input is JSON on stdin or in -in:
//
//	{
//	  "endpoints": ["https://etcd:2379"],
//	  "instances": {"controller": "tw", "md-tw-1": "tw", "td-tw-1": "tw", "sts-tw-1": "tw"},
//	  "planes":    {"md-tw-1": "md", "td-tw-1": "td", "sts-tw-1": "sts"}
//	}
//
// -format json (the default) prints the roles; -format etcdctl prints the etcdctl commands that create them on a
// cluster that has none yet. The output holds no credentials: etcdctl prompts for them when it
// adds each user.
//
// -apply adds what the cluster lacks, as root, on a cluster whose auth is on. -secrets is a directory of password files: "root", and one per user named like the user. A new user gets the password in
// its file, generated there first if there is none; an existing user keeps its password. Nothing is removed: what
// the cluster has beyond the roles is printed. Running it twice changes nothing.
//
//	mftiko-etcd-roles -in deploy.json -apply -secrets /etc/mftiko/etcd
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/BullionBear/mftiko/internal/platform/buildinfo"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

type input struct {
	state.Topology
	Planes map[string]state.Plane `json:"planes"`
}

func main() {
	version := flag.Bool("version", false, "print the release and exit")
	in := flag.String("in", "-", "deployment JSON; - for stdin")
	format := flag.String("format", "json", "json or etcdctl")
	drop := flag.String("drop", "", "print etcdctl commands that remove this instance's user and role; does not apply them")
	apply := flag.Bool("apply", false, "add what the cluster lacks, as root")
	secrets := flag.String("secrets", "", "with -apply, the directory of password files: root, and one per user")
	flag.Parse()
	if *version {
		fmt.Println(buildinfo.String())
		return
	}
	var err error
	switch {
	case *drop != "" && *apply:
		err = fmt.Errorf("-drop and -apply are exclusive")
	case *drop != "":
		err = runDrop(*in, *drop, os.Stdin, os.Stdout)
	case *apply:
		err = runApply(context.Background(), *in, *secrets, os.Stdin, os.Stdout)
	default:
		err = run(*in, *format, os.Stdin, os.Stdout)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "mftiko-etcd-roles:", err)
		os.Exit(1)
	}
}

func run(in, format string, stdin io.Reader, out io.Writer) error {
	d, err := readDeployment(in, stdin)
	if err != nil {
		return err
	}
	roles, err := state.AuthRoles(d.Topology, d.Planes)
	if err != nil {
		return err
	}
	switch format {
	case "json":
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(roles)
	case "etcdctl":
		_, err := fmt.Fprint(out, etcdctl(roles, d.Endpoints))
		return err
	default:
		return fmt.Errorf("unknown -format %q", format)
	}
}

// runDrop prints the commands that remove inst's user and role (E12-D035).
// Applying them is deployment. The full table from -format still lists the instance.
func runDrop(in, inst string, stdin io.Reader, out io.Writer) error {
	d, err := readDeployment(in, stdin)
	if err != nil {
		return err
	}
	plane, ok := d.Planes[inst]
	if !ok || (plane != state.PlaneSTS && plane != state.PlaneMD && plane != state.PlaneTD) {
		return fmt.Errorf("instance %q is not an sts, md, or td agent", inst)
	}
	fmt.Fprintf(out, "export ETCDCTL_ENDPOINTS=%s\n", quote(strings.Join(d.Endpoints, ",")))
	fmt.Fprintf(out, "etcdctl user revoke-role %s %s\n", quote(inst), quote(inst))
	fmt.Fprintf(out, "etcdctl user delete %s\n", quote(inst))
	fmt.Fprintf(out, "etcdctl role delete %s\n", quote(inst))
	return nil
}

func readDeployment(in string, stdin io.Reader) (input, error) {
	r := stdin
	if in != "-" {
		f, err := os.Open(in)
		if err != nil {
			return input{}, err
		}
		defer f.Close()
		r = f
	}
	var d input
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&d); err != nil {
		return input{}, fmt.Errorf("read deployment: %w", err)
	}
	return d, nil
}

// etcdctl renders the roles as etcdctl commands. They start by pointing etcdctl at the store.
func etcdctl(roles []state.Role, endpoints []string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "export ETCDCTL_ENDPOINTS=%s\n", quote(strings.Join(endpoints, ",")))
	for _, role := range roles {
		fmt.Fprintf(&b, "etcdctl role add %s\n", quote(role.Name))
		for _, p := range role.Permissions {
			kind := "read"
			if p.Write {
				kind = "readwrite"
			}
			fmt.Fprintf(&b, "etcdctl role grant-permission %s %s %s", quote(role.Name), kind, quote(p.Key))
			if p.RangeEnd != "" {
				fmt.Fprintf(&b, " %s", quote(p.RangeEnd))
			}
			b.WriteString("\n")
		}
		fmt.Fprintf(&b, "etcdctl user add %s\n", quote(role.Name))
		fmt.Fprintf(&b, "etcdctl user grant-role %s %s\n", quote(role.Name), quote(role.Name))
	}
	return b.String()
}

// quote makes s one shell word.
func quote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }
