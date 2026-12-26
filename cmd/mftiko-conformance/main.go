// Command mftiko-conformance runs a conformance suite against a worker command: a fake shim on fd 3, an embedded
// nats-server, and stand-ins for the worker's peers.
//
//	mftiko-conformance [-json PATH] -- <strategy worker argv>                    PROTOCOL §9.8 (E08-D028–E08-D039)
//	mftiko-conformance -plane md [-feeds F,F] [-params JSON] ... -- <MD worker argv>   PROTOCOL §13.9 (E24-D007)
//	mftiko-conformance -plane td -symbol T -tick T -qty Q -price P ... -- <TD worker argv>   PROTOCOL §14.10 (E24-D028)
//
// The TD suite places real orders on the worker's venue: point it at a testnet or a simulator.
package main

import (
	"cmp"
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
	"google.golang.org/protobuf/proto"

	mdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/mdctl/v1"
	tdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/tdctl/v1"
	"github.com/BullionBear/mftiko/contract/symbol"
	mdconformance "github.com/BullionBear/mftiko/internal/md/conformance"
	"github.com/BullionBear/mftiko/internal/platform/buildinfo"
	"github.com/BullionBear/mftiko/internal/sts/conformance"
	tdconformance "github.com/BullionBear/mftiko/internal/td/conformance"
)

const usage = `usage: mftiko-conformance [-json PATH] -- <strategy worker argv>
       mftiko-conformance -plane md [flags] -- <MD worker argv>
       mftiko-conformance -plane td -symbol TICKER -tick T -qty Q -price P [flags] -- <TD worker argv>
The TD suite places real orders: use a testnet or a simulator.`

// report is what every suite gives back.
type report interface {
	JSON() ([]byte, error)
	Table() string
	Failed() bool
}

type options struct {
	plane, json, feeds, refused, params, creds, disrupt string
	env                                                 []string
	wait                                                time.Duration

	symbol, exchTicker, kind, rest, stream, restore, lose string
	tick, step, size, qty, price, cross                   float64
	simulated                                             bool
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
	fs.StringVar(&o.plane, "plane", "sts", "what the worker is: sts (a strategy), md (PROTOCOL §13) or td (PROTOCOL §14)")
	fs.StringVar(&o.feeds, "feeds", strings.Join(mdconformance.DefaultFeeds, ","), "md: the feeds to ask for, separated by commas; each has to publish within -wait")
	fs.StringVar(&o.refused, "refused", "", "md: a feed the worker has to refuse; empty is a topic that does not exist")
	fs.StringVar(&o.params, "params", "", "md, td: the JSON object the worker gets as its params")
	fs.StringVar(&o.creds, "credentials", "", `md, td: a file with the venue credentials, {"key_type","key","secret","passphrase"}`)
	fs.StringVar(&o.disrupt, "disrupt", "", "md, td: a shell command that breaks the worker's connection to its venue (td: its private events), with the worker's pid in $WORKER_PID; empty skips the reconnect check")
	fs.DurationVar(&o.wait, "wait", 30*time.Second, "how long the venue may take. md: until a feed publishes. td: for each step of an order")
	fs.Func("env", "md, td: K=V for the worker's environment, repeatable", func(s string) error {
		if k, _, ok := strings.Cut(s, "="); !ok || k == "" {
			return errors.New("not K=V")
		}
		o.env = append(o.env, s)
		return nil
	})
	fs.StringVar(&o.symbol, "symbol", "", "td: the UniversalTicker to trade; required")
	fs.StringVar(&o.exchTicker, "exch-ticker", "", "td: the venue's own name of it; empty is the last part of -symbol")
	fs.Float64Var(&o.tick, "tick", 0, "td: its price step; required")
	fs.Float64Var(&o.step, "step", 0, "td: its quantity step; 0 is none")
	fs.Float64Var(&o.size, "contract-size", 1, "td: its contract size, unless it is spot")
	fs.Float64Var(&o.qty, "qty", 0, "td: the quantity of each order; required")
	fs.Float64Var(&o.price, "price", 0, "td: a price at which a buy rests and is not filled; required")
	fs.Float64Var(&o.cross, "cross", 0, "td: a price at which a buy is filled at once; 0 skips the fill check")
	fs.StringVar(&o.kind, "kind", "custom", "td: the account kind the worker is told")
	fs.StringVar(&o.rest, "rest-url", "", "td: InitPayload.rest_url")
	fs.StringVar(&o.stream, "stream-url", "", "td: InitPayload.stream_url")
	fs.BoolVar(&o.simulated, "simulated", false, "td: InitPayload.simulated")
	fs.StringVar(&o.restore, "restore", "", "td: a shell command that undoes -disrupt; empty is a worker that comes back by itself")
	fs.StringVar(&o.lose, "lose", "", "td: a shell command after which the venue does not answer the order $CLIENT_ORDER_ID, which comes next; empty skips the check")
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
	case "td":
		cfg, err := tdConfig(o, argv)
		if err != nil {
			return nil, err
		}
		return tdconformance.Run(context.Background(), cfg)
	default:
		return nil, fmt.Errorf("conformance: plane %q is not sts, md or td", o.plane)
	}
}

func mdConfig(o options, argv []string) (mdconformance.Config, error) {
	cfg := mdconformance.Config{Command: argv, Env: o.env, Refused: o.refused, Wait: o.wait}
	for _, f := range strings.Split(o.feeds, ",") {
		if f = strings.TrimSpace(f); f != "" {
			cfg.Feeds = append(cfg.Feeds, f)
		}
	}
	var err error
	if cfg.Params, err = paramsOf(o); err != nil {
		return cfg, err
	}
	if o.creds != "" {
		cfg.Credentials = &mdctlv1.Credentials{}
		if err := credentialsOf(o, cfg.Credentials); err != nil {
			return cfg, err
		}
	}
	if h := hook(o.disrupt); h != nil {
		cfg.Disrupt = func(ctx context.Context, pid int) error { return h(ctx, pid, "") }
	}
	return cfg, nil
}

func tdConfig(o options, argv []string) (tdconformance.Config, error) {
	cfg := tdconformance.Config{
		Command: argv, Env: o.env, Qty: o.qty, Price: o.price, Cross: o.cross, Wait: o.wait,
		Disrupt: hook(o.disrupt), Restore: hook(o.restore), Lose: hook(o.lose),
		Init: &tdctlv1.InitPayload{Kind: o.kind, RestUrl: o.rest, StreamUrl: o.stream, Simulated: o.simulated},
	}
	t, err := symbol.Parse(o.symbol)
	if err != nil {
		return cfg, fmt.Errorf("conformance: -symbol: %w", err)
	}
	cfg.Symbol = symbol.Info{
		UID: 1001, Ticker: t, ExchTicker: cmp.Or(o.exchTicker, t.Symbol), Status: symbol.Tradable,
		Filters: symbol.Filters{symbol.PriceTick: o.tick},
	}
	if o.step > 0 {
		cfg.Symbol.Filters[symbol.QtyStep] = o.step
	}
	if t.Category != symbol.Spot {
		cfg.Symbol.ContractSize = o.size
	}
	if o.restore != "" && o.disrupt == "" {
		return cfg, errors.New("conformance: -restore needs -disrupt")
	}
	if cfg.Init.Params, err = paramsOf(o); err != nil {
		return cfg, err
	}
	if o.creds != "" {
		cfg.Init.Credentials = &tdctlv1.Credentials{}
		if err := credentialsOf(o, cfg.Init.Credentials); err != nil {
			return cfg, err
		}
	}
	return cfg, nil
}

func paramsOf(o options) ([]byte, error) {
	if o.params == "" {
		return nil, nil
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(o.params), &obj); err != nil || obj == nil {
		return nil, errors.New("conformance: -params is not a JSON object")
	}
	return []byte(o.params), nil
}

func credentialsOf(o options, into proto.Message) error {
	b, err := os.ReadFile(o.creds)
	if err != nil {
		return err
	}
	if err := protojson.Unmarshal(b, into); err != nil {
		return fmt.Errorf("conformance: %s is not a credentials file", o.creds) // the error would quote it
	}
	return nil
}

// hook is a shell command that acts on the venue; nil when there is none.
func hook(command string) func(ctx context.Context, pid int, cid string) error {
	if command == "" {
		return nil
	}
	return func(ctx context.Context, pid int, cid string) error {
		cmd := exec.CommandContext(ctx, "sh", "-c", command)
		cmd.Env = append(os.Environ(), "WORKER_PID="+strconv.Itoa(pid))
		if cid != "" {
			cmd.Env = append(cmd.Env, "CLIENT_ORDER_ID="+cid)
		}
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("%w: %s", err, out)
		}
		return nil
	}
}
