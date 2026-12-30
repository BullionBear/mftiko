// Package kv is the client of the control plane's store: the cp schema of the deployment's one Postgres (PROTOCOL §3,
// E25-D001–E25-D009; migration 0015 holds the other half).
//
// The store is keys with bytes. Every change has a revision, revisions are committed in order, and a key knows the
// revision it was created and last changed at. A Txn is If(compares) Then(ops) Else(ops), done as one statement. A write
// may be fenced by a lease: it happens only while the lease is held at the epoch the writer got (Campaign), so a process
// that was replaced writes nothing more.
//
// Readers hear of changes by asking for what changed after the revision they have (Changes). Postgres wakes them
// (Changed); a wake-up may be lost, a change is not.
//
// What the keys mean, who writes which and how a term behaves is package state's.
package kv
