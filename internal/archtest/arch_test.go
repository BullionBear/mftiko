package archtest

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

const module = "github.com/BullionBear/mftiko"

// pkg is what go list says about one package.
type pkg struct {
	ImportPath string
	Imports    []string // direct, without test imports
	Deps       []string // everything it links, transitively
	Standard   bool
}

// planes are the bounded contexts under internal/; one may not import another.
var planes = []string{"internal/api", "internal/sts", "internal/md", "internal/td", "internal/sym", "internal/controller"}

// rel is a path inside the module relative to its root, and whether it is inside the module.
func rel(importPath string) (string, bool) {
	if r, ok := strings.CutPrefix(importPath, module+"/"); ok {
		return r, true
	}
	return "", false
}

// under reports whether path is one of the prefixes or below one.
func under(path string, prefixes ...string) bool {
	for _, p := range prefixes {
		if path == p || strings.HasPrefix(path, p+"/") {
			return true
		}
	}
	return false
}

func planeOf(path string) string {
	for _, p := range planes {
		if under(path, p) {
			return p
		}
	}
	return ""
}

// agentPlanes are the planes whose root package holds the agent's decisions: the Planner, the Policy and the
// domain types (DECISIONS E01-D010). The wiring to the store, NATS and the shims is in their daemon subpackage.
var agentPlanes = []string{"internal/sts", "internal/md", "internal/td"}

// pureAgent reports whether a package must link no I/O: an agent plane's root package, the controller's decisions
// (internal/controller, DECISIONS E13-D001), or the skeleton's decisions (internal/platform/agent) that the agents
// build on.
func pureAgent(path string) bool {
	return path == "internal/platform/agent" || path == "internal/controller" || slices.Contains(agentPlanes, path)
}

// forbiddenInController reports whether the controller plane must not link the package: exchange, or SYM
// (DECISIONS E13-D001, E09-D007).
func forbiddenInController(importPath string) bool {
	r, own := rel(importPath)
	return own && (under(r, "exchange") || under(r, "contract/gen/mftiko/sym"))
}

// forbiddenInPureAgent reports whether a pure agent package must not link the package: Postgres, NATS, or the platform
// packages that reach them or the shims.
func forbiddenInPureAgent(importPath string) bool {
	if under(importPath, "github.com/jackc", "github.com/nats-io") {
		return true
	}
	r, own := rel(importPath)
	return own && under(r, "internal/platform/kv", "internal/platform/state", "internal/platform/natsx", "internal/platform/shim",
		"internal/platform/agent/c3", "internal/platform/agent/runner", "internal/platform/agent/fleet",
		"internal/platform/agent/testplane")
}

// forbiddenInStrategy reports whether a strategy binary, which links sdk, must not contain the package. That includes
// contract S's gRPC code: the SDK reaches SYM through sym.v1 on NATS (E22-D005, E22-D006).
func forbiddenInStrategy(importPath string) bool {
	if under(importPath, "github.com/jackc", "github.com/lib/pq", "connectrpc.com", "google.golang.org/grpc") {
		return true
	}
	r, own := rel(importPath)
	return own && under(r, "exchange", "internal", "contract/gen/mftiko/sym/v1/symv1connect")
}

// forbiddenInSDKRuntime reports whether the SDK a strategy runs on must not link the package. The
// event log is written as raw bytes; turning it into JSON is the offline dump's (DECISIONS E20-D002).
func forbiddenInSDKRuntime(importPath string) bool {
	if under(importPath, "google.golang.org/protobuf/encoding/protojson") {
		return true
	}
	r, own := rel(importPath)
	return own && under(r, "sdk/eventlog/dump")
}

// forbiddenInExchange reports whether the exchange package, which holds the adapter interfaces, must not
// link the package: the transport and JSON libraries are the workers' and exchange/transport's, and sonic is also
// exchange/internal/codec's (DECISIONS E03-D002).
func forbiddenInExchange(importPath string) bool {
	return under(importPath, "github.com/valyala/fasthttp", "github.com/coder/websocket", "github.com/bytedance/sonic")
}

// forbiddenInSymLogic reports whether SYM's logic layer, the internal/sym root package, must not link the package:
// a protocol. Protocols are adapters in internal/sym/sym* (DECISIONS E22-D002).
func forbiddenInSymLogic(importPath string) bool {
	if under(importPath, "github.com/nats-io", "connectrpc.com", "google.golang.org/grpc", "net/http") {
		return true
	}
	r, own := rel(importPath)
	return own && under(r, "internal/platform/natsx")
}

// symAdapter is the protocol adapter path lies in, internal/sym/sym*, or "" (DECISIONS E22-D002). internal/sym/symtest
// is the conformance suite that drives every adapter, not an adapter.
func symAdapter(path string) string {
	rest, ok := strings.CutPrefix(path, "internal/sym/")
	if !ok {
		return ""
	}
	top, _, _ := strings.Cut(rest, "/")
	if !strings.HasPrefix(top, "sym") || top == "symtest" {
		return ""
	}
	return "internal/sym/" + top
}

// forbiddenInTD reports whether a package under internal/td must not link it. The account worker does not
// decode client_order_id (DECISIONS E06-D033).
func forbiddenInTD(importPath string) bool {
	r, own := rel(importPath)
	return own && under(r, "contract/wire/cloid")
}

// check returns one line per broken rule. std holds the standard library's import paths.
func check(pkgs []pkg, std map[string]bool) []string {
	var out []string
	for _, p := range pkgs {
		from, ok := rel(p.ImportPath)
		if !ok {
			continue
		}
		bad := func(imp, why string) { out = append(out, fmt.Sprintf("%s imports %s: %s", from, imp, why)) }
		for _, imp := range p.Imports {
			to, own := rel(imp)
			external := !own && !std[imp]
			switch {
			case from == "contract/symbol":
				if !std[imp] {
					bad(imp, "contract/symbol depends only on the standard library")
				}
			case under(from, "contract"):
				if own && !under(to, "contract") {
					bad(imp, "contract depends on nothing else in the repository")
				}
				if external && !under(imp, "google.golang.org/protobuf") {
					// OpenAPI codegen links the oapi-codegen runtime. The rest of contract does not (E10-D045, E00-D006).
					if under(from, "contract/gen/api") && under(imp, "github.com/oapi-codegen/runtime") {
						break
					}
					// Contract S's connect code is a package of its own, so symv1 stays protobuf only (E22-D006).
					if from == "contract/gen/mftiko/sym/v1/symv1connect" && under(imp, "connectrpc.com/connect") {
						break
					}
					bad(imp, "contract depends only on protobuf and the standard library")
				}
			case under(from, "exchange"):
				if own && !under(to, "contract", "exchange") {
					bad(imp, "exchange depends only on contract")
				}
			case from == "pkg/logger":
				if own || (external && !under(imp, "github.com/rs/zerolog")) {
					bad(imp, "pkg/logger depends only on zerolog and the standard library")
				}
			case under(from, "sdk"):
				if own && to != "pkg/logger" && !under(to, "contract", "sdk") {
					bad(imp, "sdk depends only on contract and pkg/logger")
				}
			case under(from, "examples"):
				if own && !under(to, "contract", "sdk") {
					bad(imp, "examples use only sdk and contract, as an outside author would")
				}
			case under(from, "internal/platform"):
				if own && (planeOf(to) != "" || under(to, "exchange")) {
					bad(imp, "the platform imports no plane and no exchange")
				}
			case planeOf(from) != "":
				if !own {
					break
				}
				plane := planeOf(from)
				if other := planeOf(to); other != "" && other != plane {
					bad(imp, "planes do not import each other; they meet through the store and NATS")
				}
				switch {
				case plane == "internal/api" && under(to, "exchange"):
					bad(imp, "the API does not use exchange")
				case plane == "internal/api" && under(to, "contract/gen/mftiko/sym"):
					bad(imp, "the API does not query SYM")
				case plane == "internal/controller" && under(to, "exchange"):
					bad(imp, "the controller does not use exchange")
				case plane == "internal/controller" && under(to, "contract/gen/mftiko/sym"):
					bad(imp, "the controller does not query SYM")
				case under(to, "exchange") && to != "exchange" && !under(to, "exchange/transport"):
					bad(imp, "planes use exchange's interfaces and exchange/transport only; cmd registers the exchanges")
				}
				if a, b := symAdapter(from), symAdapter(to); a != "" && b != "" && a != b {
					bad(imp, "SYM's protocol adapters do not import each other (E22-D002)")
				}
			}
			if strings.HasPrefix(imp, "oras.land/oras-go") &&
				from != "internal/platform/artifact" && from != "cmd/mftiko-pack" {
				bad(imp, "oras-go is only imported by internal/platform/artifact and cmd/mftiko-pack (E09-D009)")
			}
		}
		if from == "exchange" {
			for _, d := range p.Deps {
				if forbiddenInExchange(d) {
					out = append(out, fmt.Sprintf("%s links %s: the adapter interfaces carry no transport or JSON library", from, d))
				}
			}
		}
		if pureAgent(from) {
			for _, d := range p.Deps {
				if forbiddenInPureAgent(d) {
					out = append(out, fmt.Sprintf("%s links %s: decisions do no I/O; the wiring is in a subpackage", from, d))
				}
			}
		}
		if under(from, "internal/controller") {
			for _, d := range p.Deps {
				if forbiddenInController(d) {
					out = append(out, fmt.Sprintf("%s links %s: the controller does not use exchange or SYM", from, d))
				}
			}
		}
		if under(from, "sdk") {
			for _, d := range p.Deps {
				if forbiddenInStrategy(d) {
					out = append(out, fmt.Sprintf("%s links %s: a strategy binary has no PostgreSQL, exchange, internal or gRPC code", from, d))
				}
			}
		}
		if (under(from, "sdk") && !under(from, "sdk/md")) || under(from, "examples/strategies") {
			for _, d := range p.Deps {
				if r, own := rel(d); own && under(r, "sdk/md") {
					out = append(out, fmt.Sprintf("%s links %s: the MD worker library is not part of the strategy SDK (E24-D010)", from, d))
				}
			}
		}
		if under(from, "sdk") && !under(from, "sdk/eventlog/dump") {
			for _, d := range p.Deps {
				if forbiddenInSDKRuntime(d) {
					out = append(out, fmt.Sprintf("%s links %s: the SDK writes the event log as raw bytes; JSON is the offline dump's (E20-D002)", from, d))
				}
			}
		}
		if from == "internal/sym" {
			for _, d := range p.Deps {
				if forbiddenInSymLogic(d) {
					out = append(out, fmt.Sprintf("%s links %s: SYM's logic layer carries no protocol; adapters are in internal/sym/sym* (E22-D002)", from, d))
				}
			}
		}
		if under(from, "internal/td") {
			for _, d := range p.Deps {
				if forbiddenInTD(d) {
					out = append(out, fmt.Sprintf("%s links %s: TD does not decode client_order_id", from, d))
				}
			}
		}
		if from == "cmd/mftiko-pms-sim" {
			for _, d := range p.Deps {
				if pmsOutsideHandOff(d) {
					out = append(out, fmt.Sprintf("%s links %s: the PMS stand-in uses only the API, SYM and its own exchange key (E21-D001, #521)", from, d))
				}
			}
		}
		if under(from, "internal/cli") || from == "cmd/mftiko" {
			for _, d := range p.Deps {
				if cliOutsideAPI(d) {
					out = append(out, fmt.Sprintf("%s links %s: mftiko speaks only to the API (E11-D001)", from, d))
				}
			}
		}
	}
	return out
}

// cliOutsideAPI reports a dependency the CLI must not link. mftiko talks only to
// the API (E11-D001): the generated API client and the build identity, not
// NATS, Postgres, exchange, or another plane.
func cliOutsideAPI(importPath string) bool {
	if under(importPath, "github.com/nats-io", "github.com/jackc", "github.com/lib/pq", "oras.land") {
		return true
	}
	r, own := rel(importPath)
	if !own {
		return false
	}
	if under(r, "internal/cli", "internal/platform/buildinfo", "contract/gen/api") {
		return false
	}
	return under(r, "internal", "exchange", "contract", "sdk", "examples")
}

// pmsOutsideHandOff reports a dependency the PMS stand-in must not link. A PMS gets the API,
// SYM over NATS and its own exchange key (E21-D001, E21-D009): no Postgres driver, no
// platform or plane code, no exchange adapter. NATS is allowed for SYM only; its user cannot
// subscribe td.evt.
func pmsOutsideHandOff(importPath string) bool {
	if under(importPath, "github.com/jackc", "github.com/lib/pq", "oras.land") {
		return true
	}
	r, own := rel(importPath)
	if !own {
		return false
	}
	if under(r, "cmd/mftiko-pms-sim", "internal/platform/buildinfo", "contract/gen/api", "contract/gen/mftiko/sym", "contract/wire/cloid") {
		return false
	}
	return true
}

// goList runs go list over the whole module, with every dependency.
func goList(t *testing.T) []pkg {
	t.Helper()
	goBin, err := exec.LookPath("go")
	if err != nil {
		goBin = filepath.Join(runtime.GOROOT(), "bin", "go")
	}
	gomod, err := exec.Command(goBin, "env", "GOMOD").Output()
	if err != nil {
		t.Fatalf("go env GOMOD: %v", err)
	}
	cmd := exec.Command(goBin, "list", "-deps", "-json=ImportPath,Imports,Deps,Standard", "./...")
	cmd.Dir = filepath.Dir(strings.TrimSpace(string(gomod)))
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	raw, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list: %v\n%s", err, stderr.String())
	}
	var pkgs []pkg
	dec := json.NewDecoder(bytes.NewReader(raw))
	for {
		var p pkg
		if err := dec.Decode(&p); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatalf("decode go list: %v", err)
		}
		pkgs = append(pkgs, p)
	}
	return pkgs
}

func TestDependencyRules(t *testing.T) {
	pkgs := goList(t)
	std := map[string]bool{}
	var own []string
	for _, p := range pkgs {
		std[p.ImportPath] = p.Standard
		if r, ok := rel(p.ImportPath); ok {
			own = append(own, r)
		}
	}
	// The rules key on paths; if a block moved, they would pass by matching nothing.
	for _, want := range []string{"contract/symbol", "contract/wire/frame", "exchange", "sdk", "sdk/eventlog/dump", "pkg/logger", "internal/platform/state",
		"internal/platform/agent", "internal/platform/agent/runner", "internal/platform/natsx", "internal/platform/shim",
		"internal/platform/artifact", "cmd/mftiko-pack",
		"internal/md", "internal/td", "internal/sts", "internal/sym", "internal/sym/symnats", "internal/api",
		"internal/controller", "internal/controller/daemon",
		"internal/cli", "cmd/mftiko"} {
		if !slices.Contains(own, want) {
			t.Fatalf("package %s not found: update the rules in this file (DECISIONS E00-D006) to the new layout", want)
		}
	}
	for _, v := range check(pkgs, std) {
		t.Error(v)
	}
}

// The control plane's state is in the one Postgres (E25-D001). go.mod also names what only a test imports.
func TestNoEtcd(t *testing.T) {
	b, err := os.ReadFile("../../go.mod")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "go.etcd.io") {
		t.Error("go.mod names a module of etcd")
	}
}

// The checker itself: each kind of violation is reported, and the allowed edges are not.
func TestCheckReportsViolations(t *testing.T) {
	m := func(p string) string { return module + "/" + p }
	pkgs := []pkg{
		{ImportPath: m("internal/md"), Imports: []string{
			m("internal/md/conn"), m("internal/platform/state"), m("contract/symbol"), m("exchange"), "fmt", // allowed
			m("internal/td"),      // another plane
			m("exchange/binance"), // a concrete exchange
		}},
		{ImportPath: m("internal/md/conn"), Imports: []string{m("exchange/transport"), m("exchange/transport/ws")}}, // allowed
		{ImportPath: m("internal/td/account"), Imports: []string{m("exchange/transport/fasthttp")}},                 // allowed
		{ImportPath: m("internal/td/account"), Deps: []string{m("contract/wire/cloid")}},                            // E06-D033
		{ImportPath: m("internal/sym/refresh"), Imports: []string{m("exchange/transportx")}},                        // not exchange/transport
		{ImportPath: m("internal/api"), Imports: []string{m("exchange"), m("contract/gen/mftiko/sym/v1"), m("contract/gen/mftiko/state/v1")}},
		{ImportPath: m("internal/api/venue"), Imports: []string{m("exchange/transport/fasthttp")}},
		{ImportPath: m("internal/platform/agent"), Imports: []string{m("contract/gen/mftiko/shim/v1"), m("internal/sts"), m("exchange")}},
		{ImportPath: m("exchange/okx"), Imports: []string{m("exchange"), m("contract/symbol"), m("internal/platform/state")}},
		{ImportPath: m("exchange"), Imports: []string{"github.com/valyala/fasthttp"},
			Deps: []string{"github.com/valyala/fasthttp", "github.com/coder/websocket/internal/errd", "github.com/bytedance/sonic/ast"}},
		{ImportPath: m("exchange/transport/fasthttp"), Imports: []string{m("exchange"), m("exchange/transport"), "github.com/valyala/fasthttp"},
			Deps: []string{"github.com/valyala/fasthttp", m("exchange")}}, // the transport: free
		{ImportPath: m("contract/symbol"), Imports: []string{"context", "google.golang.org/protobuf/proto", "github.com/rs/zerolog", m("exchange")}},
		{ImportPath: m("sdk"), Imports: []string{m("contract/wire/frame"), m("pkg/logger"), m("internal/platform/natsx")},
			Deps: []string{"fmt", m("contract/wire/frame"), "github.com/jackc/pgx/v5", m("exchange"), m("contract/wire/c4")}},
		{ImportPath: m("sdk/internal/dispatch"), Deps: []string{"google.golang.org/protobuf/encoding/protojson", m("sdk/eventlog/dump")}},
		{ImportPath: m("sdk/eventlog/dump"), Deps: []string{"google.golang.org/protobuf/encoding/protojson"}}, // the offline dump: allowed
		{ImportPath: m("pkg/logger"), Imports: []string{"fmt", "github.com/rs/zerolog", m("internal/platform/buildinfo"), "github.com/nats-io/nats.go"}},
		{ImportPath: m("examples/strategies/x"), Imports: []string{m("sdk"), m("internal/md")}},
		{ImportPath: m("examples/strategies/y"), Imports: []string{m("sdk/md")}, Deps: []string{m("sdk/md")}}, // E24-D010
		{ImportPath: m("sdk/internal/mdpath"), Deps: []string{m("sdk/md")}},                                   // E24-D010
		{ImportPath: m("examples/md/go"), Imports: []string{m("sdk/md")}, Deps: []string{m("sdk/md")}},        // an MD worker: allowed
		{ImportPath: m("internal/td"), Imports: []string{m("internal/platform/agent")},
			Deps: []string{m("internal/platform/agent"), m("internal/platform/agent/runner"), "github.com/nats-io/nats.go"}},
		{ImportPath: m("internal/td/daemon"), Imports: []string{m("internal/platform/agent/runner")}, // the wiring: free
			Deps: []string{m("internal/platform/agent/runner"), m("internal/platform/state"), "github.com/jackc/pgx/v5"}},
		{ImportPath: m("internal/platform/agent"), Deps: []string{m("internal/platform/shim")}},
		{ImportPath: m("internal/controller"), Deps: []string{"github.com/jackc/pgx/v5", m("internal/platform/state")}},
		{ImportPath: m("internal/controller/daemon"), Imports: []string{
			m("exchange"), m("exchange/binance"), m("contract/gen/mftiko/sym/v1"), m("internal/md"),
		}},
		{ImportPath: m("cmd/mftiko-md-agent"), Imports: []string{m("exchange/all"), m("internal/md"), m("internal/td")}},
		{ImportPath: "github.com/jackc/pgx/v5", Imports: []string{m("internal/md")}},                  // outside the module: ignored
		{ImportPath: m("internal/platform/artifact"), Imports: []string{"oras.land/oras-go/v2"}},      // E09-D009: allowed
		{ImportPath: m("cmd/mftiko-pack"), Imports: []string{"oras.land/oras-go/v2/registry/remote"}}, // E09-D009: allowed
		{ImportPath: m("cmd/mftiko-sts-agent"), Imports: []string{"oras.land/oras-go/v2"}},            // E09-D009
		{ImportPath: m("contract/gen/api/v1"), Imports: []string{
			"github.com/oapi-codegen/runtime", "github.com/oapi-codegen/runtime/types", // E10-D045: allowed
			"github.com/rs/zerolog", // not the runtime
		}},
		{ImportPath: m("contract/wire/frame"), Imports: []string{"github.com/oapi-codegen/runtime"}},                                             // not contract/gen/api
		{ImportPath: m("contract/gen/mftiko/sym/v1/symv1connect"), Imports: []string{"connectrpc.com/connect", m("contract/gen/mftiko/sym/v1")}}, // E22-D006: allowed
		{ImportPath: m("contract/gen/mftiko/sym/v1"), Imports: []string{"connectrpc.com/connect"}},                                               // not symv1connect
		{ImportPath: m("sdk/internal/symclient"), Deps: []string{m("contract/gen/mftiko/sym/v1"), m("contract/gen/mftiko/sym/v1/symv1connect"),
			"connectrpc.com/connect", "google.golang.org/grpc"}},
		{ImportPath: m("internal/api/symproxy"), Imports: []string{m("contract/gen/mftiko/sym/v1/symv1connect")}},
		{ImportPath: m("internal/controller/daemon"), Deps: []string{m("contract/gen/mftiko/sym/v1/symv1connect")}},
		{ImportPath: m("internal/sym"), Imports: []string{m("internal/platform/natsx"), m("contract/gen/mftiko/sym/v1")},
			Deps: []string{m("internal/platform/natsx"), "github.com/nats-io/nats.go", "net/http", "connectrpc.com/connect",
				"google.golang.org/grpc", "google.golang.org/protobuf/proto", m("contract/gen/mftiko/sym/v1")}},
		{ImportPath: m("internal/sym/symnats"), Imports: []string{m("internal/sym"), m("internal/platform/natsx")},
			Deps: []string{m("internal/platform/natsx"), "github.com/nats-io/nats.go"}}, // an adapter: free
		{ImportPath: m("internal/sym/symgrpc"), Imports: []string{m("internal/sym"), m("internal/sym/symnats"), "connectrpc.com/connect"}},
		{ImportPath: m("internal/sym/symhttp/ws"), Imports: []string{m("internal/sym/symhttp"), m("internal/sym/symgrpc")}},
		{ImportPath: m("internal/sym/symtest"), Imports: []string{m("internal/sym/symnats"), m("internal/sym/symgrpc")}}, // the conformance suite: allowed
		{ImportPath: m("cmd/mftiko"), Deps: []string{m("internal/cli"), m("internal/md")}},
		{ImportPath: m("internal/cli"), Deps: []string{m("contract/gen/api/v1"), m("internal/platform/buildinfo"), "github.com/jackc/pgx/v5"}},
	}
	std := map[string]bool{"fmt": true, "context": true}
	got := check(pkgs, std)
	want := []string{
		"internal/md imports " + m("internal/td"),
		"internal/md imports " + m("exchange/binance"),
		"internal/sym/refresh imports " + m("exchange/transportx"),
		"internal/api imports " + m("exchange"),
		"internal/api/venue imports " + m("exchange/transport/fasthttp"),
		"internal/api imports " + m("contract/gen/mftiko/sym/v1"),
		"internal/platform/agent imports " + m("internal/sts"),
		"internal/platform/agent imports " + m("exchange"),
		"exchange/okx imports " + m("internal/platform/state"),
		"exchange links github.com/valyala/fasthttp",
		"exchange links github.com/coder/websocket/internal/errd",
		"exchange links github.com/bytedance/sonic/ast",
		"contract/symbol imports google.golang.org/protobuf/proto",
		"contract/symbol imports github.com/rs/zerolog",
		"contract/symbol imports " + m("exchange"),
		"sdk imports " + m("internal/platform/natsx"),
		"pkg/logger imports " + m("internal/platform/buildinfo"),
		"pkg/logger imports github.com/nats-io/nats.go",
		"sdk links github.com/jackc/pgx/v5",
		"sdk links " + m("exchange"),
		"sdk/internal/dispatch links google.golang.org/protobuf/encoding/protojson",
		"sdk/internal/dispatch links " + m("sdk/eventlog/dump"),
		"examples/strategies/x imports " + m("internal/md"),
		"examples/strategies/y links " + m("sdk/md"),
		"sdk/internal/mdpath links " + m("sdk/md"),
		"internal/td/account links " + m("contract/wire/cloid"),
		"internal/td links " + m("internal/platform/agent/runner"),
		"internal/td links github.com/nats-io/nats.go",
		"internal/platform/agent links " + m("internal/platform/shim"),
		"internal/controller links github.com/jackc/pgx/v5",
		"internal/controller links " + m("internal/platform/state"),
		"internal/controller/daemon imports " + m("exchange"),
		"internal/controller/daemon imports " + m("exchange/binance"),
		"internal/controller/daemon imports " + m("contract/gen/mftiko/sym/v1"),
		"internal/controller/daemon imports " + m("internal/md"),
		"cmd/mftiko-sts-agent imports oras.land/oras-go/v2",
		"contract/gen/api/v1 imports github.com/rs/zerolog",
		"contract/wire/frame imports github.com/oapi-codegen/runtime",
		"contract/gen/mftiko/sym/v1 imports connectrpc.com/connect",
		"sdk/internal/symclient links " + m("contract/gen/mftiko/sym/v1/symv1connect"),
		"sdk/internal/symclient links connectrpc.com/connect",
		"sdk/internal/symclient links google.golang.org/grpc",
		"internal/api/symproxy imports " + m("contract/gen/mftiko/sym/v1/symv1connect"),
		"internal/controller/daemon links " + m("contract/gen/mftiko/sym/v1/symv1connect"),
		"internal/sym links " + m("internal/platform/natsx"),
		"internal/sym links github.com/nats-io/nats.go",
		"internal/sym links net/http",
		"internal/sym links connectrpc.com/connect",
		"internal/sym links google.golang.org/grpc",
		"internal/sym/symgrpc imports " + m("internal/sym/symnats"),
		"internal/sym/symhttp/ws imports " + m("internal/sym/symgrpc"),
		"cmd/mftiko links " + m("internal/md"),
		"internal/cli links github.com/jackc/pgx/v5",
	}
	if len(got) != len(want) {
		t.Errorf("%d violations, want %d:\n%s", len(got), len(want), strings.Join(got, "\n"))
	}
	for _, w := range want {
		if !slices.ContainsFunc(got, func(g string) bool { return strings.HasPrefix(g, w+":") }) {
			t.Errorf("not reported: %s", w)
		}
	}
}
