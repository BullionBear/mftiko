// Package conformance checks an MD worker against PROTOCOL §13, one check for each group of its rules (E24-D007).
//
// It is a black box: a fake shim on fd 3, an embedded nats-server that enforces the worker's JWT, and a stand-in for
// SYM over a table in memory. The worker brings its market data: a venue, or a simulator the author points it
// at with -params. So the suite says nothing about whether prices are right. It says whether a strategy, the SDK
// and the MD agent can rely on what the worker publishes and answers.
//
// The built-in mftiko-md-conn runs the same checks against a fake venue, through Config.BuiltIn.
package conformance
