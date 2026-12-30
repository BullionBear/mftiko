package state

import (
	"errors"

	"github.com/BullionBear/mftiko/internal/platform/kv"
)

var (
	// ErrBadKey: the key is not Root/{plane}/{inst}/... with a known plane and a valid instance name.
	ErrBadKey = errors.New("state: bad key")
	// ErrUnknownPlane: a plane other than sts, md, td and ctl.
	ErrUnknownPlane = errors.New("state: unknown plane")
	// ErrBadTopology: Topology.Validate failed.
	ErrBadTopology = errors.New("state: bad topology")
	// ErrUnknownInstance: the instance is not in the topology.
	ErrUnknownInstance = errors.New("state: unknown instance")
	// ErrStoreClosed: Store.Close was called.
	ErrStoreClosed = kv.ErrClosed

	// ErrBadOptions: TermOptions without an ID or with a negative TTL; a Mirror without a reader or prefix, or with
	// a negative option.
	ErrBadOptions = errors.New("state: bad options")
	// ErrSessionLost: the lease ran out, or was not renewed soon enough to be sure that it has not (E01-D014); this
	// process is no longer the leader. The term has ended: exit and let systemd restart the agent.
	ErrSessionLost = errors.New("state: lease lost")
	// ErrSuperseded: a write found the lease at another epoch, or held by nobody (PROTOCOL §3.2 W2).
	// The term has ended: exit and let systemd restart the agent, no retry.
	ErrSuperseded = errors.New("state: superseded")
	// ErrClosed: Term.Close was called.
	ErrClosed = errors.New("state: term closed")

	// ErrBadRange: a range that leaves its instance.
	ErrBadRange = errors.New("state: range leaves its instance")
	// ErrNotWriter: the write touches a key this agent or controller is not the writer of (PROTOCOL §3.2 W1),
	// including incarnations outside Incarnations, and the AgentRecord outside PutRecord.
	ErrNotWriter = errors.New("state: not this writer's key")
	// ErrRetired: /retired/{inst} is present. The agent must not campaign or write an AgentRecord (E12-D036).
	ErrRetired = errors.New("state: instance is retired")

	// ErrBadIncarnation: a stored incarnation is not a uint32 in canonical decimal form.
	ErrBadIncarnation = errors.New("state: bad incarnation")
	// ErrIncarnationConflict: the stored incarnation kept changing under Next (PROTOCOL §3.2 W6.3).
	ErrIncarnationConflict = errors.New("state: incarnation conflict")
	// ErrIncarnationExhausted: the worker key has taken every uint32.
	ErrIncarnationExhausted = errors.New("state: incarnations exhausted")
	// ErrNotSTS: only the STS agent deletes incarnation keys (PROTOCOL §3.2 W6.5).
	ErrNotSTS = errors.New("state: only STS forgets incarnations")
	// ErrNotController: the controller campaigns only as ControllerInstance (E09-D007).
	ErrNotController = errors.New("state: the controller's instance is " + ControllerInstance)
	// ErrNoWorkers: incarnations belong to the agent planes; the controller has no workers.
	ErrNoWorkers = errors.New("state: plane has no workers")
)
