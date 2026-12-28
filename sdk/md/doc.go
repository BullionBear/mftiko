// Package md is a Go library for writing an MD worker: a program that brings market data of your own to mftiko
// strategies (PROTOCOL §13, DECISIONS E24-D010). It is optional. The protocol is the contract, and a worker in any
// language that keeps it is as good.
//
// The author writes a Source: which feeds it can serve, and a Run that dials, subscribes and decodes. Main does the
// rest of §13:
//
//	func main() {
//		os.Exit(md.Main(md.Config{Name: "my-md", Open: func(ctx context.Context, in md.Init) (md.Source, error) {
//			return newSource(in)
//		}}))
//	}
//
// examples/md/go is a complete one. Check a worker with mftiko-conformance -plane md before a strategy uses it.
//
// The built-in worker, mftiko-md-conn, runs on the same Publisher: conn_epoch and seq, the envelope, the UID, the
// tapes, the book snapshots, md.view and the Report are written once.
//
// The strategy SDK does not link this package.
package md
