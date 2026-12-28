// Package state is the control plane, in one etcd: key layout under /mftiko/v1, writer-key fencing, and leases (E00-D004,
// E25-D002, PROTOCOL §3).
//
// # Implemented
//
//   - Keys (keys.go): a builder for every row of PROTOCOL §3.1, prefixes for the listed and watched ones,
//     WorkerHash (h in PROTOCOL §2), and Owner, the instance a key belongs to.
//
//   - The store (topology.go, store.go): Topology names the store's endpoints and the instances. Store dials it on first
//     use, on a goroutine of its own, and hands out read-only Readers (E25-D002).
//
//   - Terms (term.go): an agent and the controller (PlaneCtl, E09-D007) campaign the same way. Campaign wins the
//     instance's election, bumps the persisted epoch, takes the writer key and records its rev R (PROTOCOL §3.2 W2 steps
//     1-3). A term ends, once and for good, when its session is lost, the writer key shows a newer epoch, or it is
//     closed. PutRecord writes the AgentRecord on the session's lease, the only lease there is (W7). Once the term ends
//     the session is no longer renewed, and Close revokes it, so the record goes with the agent: readers tell a live
//     agent from the last state a gone one left behind.
//
//   - Fenced writes (write.go): Term.Put, Delete and Txn run as one txn conditioned on the writer key still having rev R
//     (W2 step 4); a caller's Txn is nested inside it. A failed condition ends the term with ErrSuperseded, without
//     retry. They also enforce W1: a term puts and deletes only the keys whose writer it is in §3.1 (ErrNotWriter
//     otherwise). An agent writes its own status, ack and bookkeeping keys, bound to no lease; the controller writes
//     every agent instance's demands. No write reaches the election, epoch or writer keys, incarnations outside
//     Incarnations, the AgentRecord outside PutRecord, another process's keys, or the API server's. These are the only
//     write path: Store exposes readers only.
//
//   - Incarnations (incarnation.go): LoadIncarnations reads the agent's counters once per term; Next takes a
//     worker key's next number in one fenced txn before the spawn (W6, E01-D006), so a superseded agent gets none;
//     Forget deletes an STS session's counter once it is terminal.
//
//   - Mirrors (mirror.go): Mirror keeps an in-memory copy of one prefix (W4): a paged list at one
//     revision, then a watch that requires a leader. A compacted watch relists (dropping keys whose deletes were
//     compacted away); a broken one is reopened from the last applied event. A probe relists when the cluster was
//     replaced or rebuilt, and reopens a watch that went silent. Readers act level-triggered on Notify, Snapshot
//     and Take; LastContact says how fresh the copy is, WaitRev waits for a revision.
//
//   - Auth (store.go, rbac.go): AuthDial connects as the process's own user. The client authenticates again when its token
//     expires or the users and roles change. AuthRoles derives the users and roles from the instances, so that etcd
//     enforces W1 as Term does: a write the write scope would refuse, etcd refuses too. The api role is the exception on
//     status/: that prefix's write is what lets W5 delete it, and etcd cannot refuse a put there (E10-D040).
//
// Only the AgentRecord is bound to a lease; demands, acks and WorkerStatus are not (PROTOCOL §3.3, §3.2 W7).
package state
