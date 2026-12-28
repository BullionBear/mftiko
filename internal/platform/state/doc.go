// Package state is the control plane: the key layout under /mftiko/v1, who may write what, terms and their fencing, and
// the live copies readers act on (PROTOCOL §3). It is made of internal/platform/kv, the store in Postgres (E25-D001).
//
//   - Keys (keys.go): a builder for every row of PROTOCOL §3.1, prefixes for the listed ones, WorkerHash (h in PROTOCOL
//     §2), and Owner, the instance a key belongs to.
//
//   - The store (topology.go, store.go): Topology names the instances. Store connects on first use as the role in its
//     DSN, and hands out read-only Readers (E25-D002).
//
//   - Terms (term.go): an agent and the controller (PlaneCtl, E09-D007) campaign the same way. Campaign takes the
//     instance's lease, which gives the term its epoch (PROTOCOL §3.2 W2). A term ends, once and for good, when its
//     lease cannot be renewed in time, another process has taken it, or it is closed. PutRecord writes the AgentRecord,
//     which the store deletes together with the lease (W7): readers tell a live agent from the last state a gone one
//     left behind.
//
//   - Fenced writes (write.go): Term.Put, Delete and Txn carry the term's epoch, and the store refuses them once the
//     lease has another; the term then ends with ErrSuperseded, without retry. They also enforce W1: a term puts and
//     deletes only the keys whose writer it is in §3.1 (ErrNotWriter otherwise). An agent writes its own status, ack and
//     bookkeeping keys; the controller writes every agent instance's demands. No write reaches incarnations outside
//     Incarnations, the AgentRecord outside PutRecord, another process's keys, or the API server's. These are the only
//     write path: Store exposes readers only, and APIWriter for the API server (W10).
//
//   - Incarnations (incarnation.go): LoadIncarnations reads the agent's counters once per term; Next takes a
//     worker key's next number in one fenced txn before the spawn (W6, E01-D006), so a superseded agent gets none;
//     Forget deletes an STS session's counter once it is terminal.
//
//   - Mirrors (mirror.go): Mirror keeps an in-memory copy of one prefix (W4): a list, then what changed since, whenever
//     the store says something did and every second in any case. It lists again when deletions it has not seen are
//     forgotten, or the store is another one, restored from a backup. Readers act level-triggered on Notify, Snapshot
//     and Take; LastContact says how fresh the copy is, WaitRev waits for a revision.
//
//   - Roles (roles.go): StoreRoles derives the Postgres roles and their permissions from the instances, so that the
//     store enforces W1 as Term does: a write the write scope would refuse, the store refuses too (E25-D009).
package state
