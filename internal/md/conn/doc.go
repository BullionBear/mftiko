// Package conn is one MD conn worker: a single websocket for a (venue, route, n), the diff
// from the latest desired subscription, and publication of decoded events on md.v1.f (E04-D002, E04-D003, E04-D009, E04-D055).
//
// What a frame means is exchange.Session. The socket, its pings, its idle timeout and its
// MaxLifetime are exchange/transport/ws. That package never reconnects. This one does. The dial
// right after a drop is immediate. A dial that fails waits, then twice as long, up to a cap.
// conn_epoch increases only after a dial succeeds, and each feed's seq starts at 1 on that
// connection. Both ride in the envelope. Before the dial, Serve writes the number it is about
// to use into a C4 Report, so the shim holds it before any md.v1.f byte of that connection exists.
// When Config.Bus is set, a change in NATS connectivity rides on that Report as bus_up and does not
// change a feed's SUBSCRIBED state. A failed dial does not consume the number. The agent copies the shim's report into the next
// Init; this package does not.
//
// At Init the process loads this venue's active symbol table and follows sym.v1.changed.{venue}. A reconcile
// loop turns the agent's topic.UniversalTicker list into atoms with that table and subscribes the
// difference. The UID on that row is copied onto the feed and written into every md.f payload and
// every md.view book snapshot (E08-D065). A worker started without a table applies atom ids from the
// assignment instead.
//
// Depth updates are folded into a sdk/book ring on this connection (E04-D024–E04-D034, E04-D053). The only
// book feed is orderbook_delta. It forwards each normalized increment unchanged. A reset and the
// book md.view reads are the levels inside the ring. SnapshotREST takes one snapshot at
// BookSync.Depth() and then only increments; it refetches only on a sequence gap or a checksum
// failure (E04-D026). A subscription of the retired name orderbook is rejected as invalid.
// SnapshotStream does not: a gap or a checksum failure unsubscribes and subscribes that one
// channel after a per-book backoff, and the venue's next snapshot is the reset (E04-D034). The book
// dies with the connection: reconnect starts again, and conn_epoch changes only when the dial
// succeeds. A resync keeps the epoch and takes the next seq of each feed. SnapshotREST depth
// runs in this process, off the read goroutine, so a ping still gets an answer. Tape is one
// ring per feed for trade, aggtrade and liquidation. md.view answers from that ring, or from
// the current in-window book, without taking the connection lock. Serve is what
// cmd/mftiko-md-conn runs.
//
// conn_epoch, seq, the envelope, the tapes, the view answers and the Report are sdk/md's Publisher, which a worker
// outside this repository uses as well (E24-D010, E24-D021).
package conn
