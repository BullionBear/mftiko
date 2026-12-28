// Package conformance is the black-box suite for a TD worker (PROTOCOL §14.10, DECISIONS E24-D028): a fake shim on fd 3,
// an embedded nats-server that enforces the permissions a deployment gives, and a stand-in for SYM. The venue is the
// worker's own, a testnet or a simulator, and the suite places real orders on it.
//
// It cannot see the venue. So it judges what a strategy, its SDK and the TD agent rely on: what is said about an order
// and when, that nothing is said twice or taken back, and that the state asked for is the state the events add up to.
package conformance
