// Package conform is what the MD and TD conformance suites share (PROTOCOL §13.9): a fake shim that runs one
// worker process and records its C4 frames, an embedded nats-server that checks JWTs and reports every
// permission violation, and the report format of mftiko-conformance (PROTOCOL §9.8).
package conform
