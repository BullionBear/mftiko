// Command mftiko-conformance runs a conformance suite against a worker command: a fake shim on fd 3, an embedded
// nats-server, and stand-ins for the worker's peers.
//
//	mftiko-conformance [-json PATH] -- <strategy worker argv>                    PROTOCOL §9.8 (E08-D028–E08-D039)
//	mftiko-conformance -plane md [-feeds F,F] [-params JSON] ... -- <MD worker argv>   PROTOCOL §13.9 (E24-D007)
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	mdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/mdctl/v1"
	mdconformance "github.com/BullionBear/mftiko/internal/md/conformance"
	"github.com/BullionBear/mftiko/internal/platform/buildinfo"
	"github.com/BullionBear/mftiko/internal/sts/conformance"
)

const usage = `usage: mftiko-conformance [-json PATH] -- <strategy worker argv>
       mftiko-conformance -plane md [flags] -- <MD worker argv>`

// report is what both suites give back.
type report interface {
	JSON() ([]byte, error)
	Table() string
	Failed() bool
}

type options struct {
	plane, json, feeds, refused, params, creds, disrupt string
	env                                                 []string
	wait                                                time.Duration
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	var o options
	fs := flag.NewFlagSet("mftiko-conformance", flag.ContinueOnError)
	fs.SetOutput(stderr)
	version := fs.Bool("version", false, "print the release and exit")
	fs.StringVar(&o.json, "json", "", "also write the JSON report to this path")
	fs.StringVar(&o.plane, "plane", "sts", "what the worker is: sts (a strategy) or md (PROTOCOL §13)")
	fs.StringVar(&o.feeds, "feeds", strings.Join(mdconformance.DefaultFeeds, ","), "md: the feeds to ask for, separated by commas; each has to publish within -wait")
	fs.StringVar(&o.refused, "refused", "", "md: a feed the worker has to refuse; empty is a topic that does not exist")
	fs.StringVar(&o.params, "params", "", "md: the JSON object the worker gets as its params")
	fs.StringVar(&o.creds, "credentials", "", `md: a file with the venue credentials, {"key_type","key","secret","passphrase"}`)
	fs.StringVar(&o.disrupt, "disrupt", "", "md: a shell command that breaks the worker's connection to its venue, with the worker's pid in $WORKER_PID; empty skips the reconnect check")
	fs.DurationVar(&o.wait, "wait", 30*time.Second, "md: how long the worker may take to subscribe, and each feed to publish")
	fs.Func("env", "md: K=V for the worker's environment, repeatable", func(s string) error {
		if k, _, ok := strings.Cut(s, "="); !ok || k == "" {
			return errors.New("not K=V")
		}
		o.env = append(o.env, s)
		return nil
	})
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *version {
		fmt.Fprintln(stdout, buildinfo.String())
		return 0
	}
	if fs.NArg() == 0 {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	rep, err := suite(o, fs.Args())
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	raw, err := rep.JSON()
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	raw = append(raw, '\n')
	if _, err := stdout.Write(raw); err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	if o.json != "" {
		if err := os.WriteFile(o.json, raw, 0o644); err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
	}
	fmt.Fprint(stderr, rep.Table())
	if rep.Failed() {
		return 1
	}
	return 0
}

func suite(o options, argv []string) (report, error) {
	switch o.plane {
	case "sts":
		return conformance.Run(context.Background(), conformance.Config{Command: conformance.Command(argv)})
	case "md":
		cfg, err := mdConfig(o, argv)
		if err != nil {
			return nil, err
		}
		return mdconformance.Run(context.Background(), cfg)
	default:
		return nil, fmt.Errorf("conformance: plane %q is not sts or md", o.plane)
	}
}

func mdConfig(o options, argv []string) (mdconformance.Config, error) {
	cfg := mdconformance.Config{Command: argv, Env: o.env, Refused: o.refused, Wait: o.wait}
	for _, f := range strings.Split(o.feeds, ",") {
		if f = strings.TrimSpace(f); f != "" {
			cfg.Feeds = append(cfg.Feeds, f)
		}
	}
	if o.params != "" {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal([]byte(o.params), &obj); err != nil {
			return cfg, errors.New("conformance: -params is not a JSON object")
		}
		cfg.Params = []byte(o.params)
	}
	if o.creds != "" {
		b, err := os.ReadFile(o.creds)
		if err != nil {
			return cfg, err
		}
		cfg.Credentials = &mdctlv1.Credentials{}
		if err := protojson.Unmarshal(b, cfg.Credentials); err != nil {
			return cfg, fmt.Errorf("conformance: %s is not a credentials file", o.creds) // the error would quote it
		}
	}
	if o.disrupt != "" {
		cfg.Disrupt = func(ctx context.Context, pid int) error {
			cmd := exec.CommandContext(ctx, "sh", "-c", o.disrupt)
			cmd.Env = append(os.Environ(), "WORKER_PID="+strconv.Itoa(pid))
			out, err := cmd.CombinedOutput()
			if err != nil {
				return fmt.Errorf("%w: %s", err, out)
			}
			return nil
		}
	}
	return cfg, nil
}
