package agent

import (
	"bytes"
	"regexp"

	shimv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/shim/v1"
	"github.com/BullionBear/mftiko/internal/platform/agent/declared"
)

// An account may name the program that trades it (E24-D023). The agent does not read its params nor know its venue:
// it runs one worker an account, as for the built-in one, and that worker keeps the same contract (PROTOCOL §14).

// Ack reasons of a declared worker the agent gives by itself.
const (
	// ReasonWorkersOff is an instance that was not told to run declared workers (E24-D026).
	ReasonWorkersOff = "workers_not_enabled"
	reasonBadWorker  = "bad worker"
	// updatePrefix starts the reason of a READY ack while the worker that serves the account is not the one its
	// declaration names yet (E24-D025).
	updatePrefix = "worker_update: "
)

var workerCodePat = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// Worker is an account's declared TD implementation.
type Worker struct {
	Repository, Code string // Code is the image digest
	Params           []byte // the author's JSON object, for Init
}

func (w *Worker) valid() bool { return w.Repository != "" && workerCodePat.MatchString(w.Code) }

func (w *Worker) same(o *Worker) bool {
	return w == o || w != nil && o != nil && w.Code == o.Code && bytes.Equal(w.Params, o.Params)
}

// Workers is where the declared implementations come from (E24-D009).
type Workers interface {
	// Want is every declaration in use, at each commit. What it names is fetched and kept; the rest may go.
	Want(ws []*Worker)
	// Ready says whether w can be started now. reason is why it cannot; permanent is a reason that no retry changes.
	Ready(w *Worker) (ok bool, reason string, permanent bool)
	// Launch is the process of w, with env added to the artifact's.
	Launch(w *Worker, env []string) (*shimv1.Launch, error)
}

// DeclaredWorkers runs what accounts declare from their registries. Its artifacts are kind td.account.
func DeclaredWorkers(st *declared.Store) Workers { return declaredWorkers{st} }

type declaredWorkers struct{ *declared.Store }

func ref(w *Worker) declared.Ref { return declared.Ref{Repository: w.Repository, Digest: w.Code} }

func (d declaredWorkers) Want(ws []*Worker) {
	refs := make([]declared.Ref, len(ws))
	for i, w := range ws {
		refs[i] = ref(w)
	}
	d.Store.Want(refs)
}

func (d declaredWorkers) Ready(w *Worker) (bool, string, bool) { return d.Store.Ready(ref(w)) }

func (d declaredWorkers) Launch(w *Worker, env []string) (*shimv1.Launch, error) {
	return d.Store.Launch(ref(w), env)
}

// choice is the worker an account gets now.
type choice struct {
	spec Spec
	run  bool
	// wait is why it is not the declared one yet, "" when it is. With run, the one before goes on meanwhile.
	wait      string
	permanent bool // waiting does not help
}

// choose is want, unless its artifact is not here. Then the worker that serves the account goes on, however long that
// takes and even if the new one can never be had: a bad digest must not take a trading account offline (E24-D025).
func (in planIn) choose(id int64, want Spec) choice {
	obs, seen := in.observed[WorkerKey(id)]
	live := seen && !obs.State.Ended() // a lost one may still run
	if live && obs.SpecHash == want.Hash() {
		return choice{spec: want, run: true}
	}
	old, had := in.prev[id]
	c := choice{spec: want, run: true}
	switch {
	case want.Worker != nil:
		c.run, c.wait, c.permanent = in.workers.Ready(want.Worker)
	case had && (old.Worker != nil || old.held != "") && in.pending != nil:
		// Back to the built-in worker, which this host may not have pulled: it ran none.
		c.wait = in.pending()
		c.run = c.wait == ""
	}
	if c.run {
		return choice{spec: want, run: true}
	}
	switch {
	case had && old.held == "" && old.Hash() != want.Hash():
		// Its credentials may be the ones that changed. The old ones go on until the new worker can have the new ones.
		c.spec, c.run = old, true
	case live:
		// This agent did not start it, so all it knows is its identity: enough to leave it alone.
		c.spec, c.run = Spec{APIID: id, held: obs.SpecHash}, true
	}
	return c
}
