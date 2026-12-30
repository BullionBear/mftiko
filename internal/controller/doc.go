// Package controller is the controller's pure logic (DECISIONS E13-D001). It names
// values the daemon writes, derives demands from session specs (N1), decides
// bindings, start and the end of a session (N2, N3), and plans the deletes of
// a session that has ended and of demands whose session is gone (N4, N5).
// Input is the global view (E13-D020); output is the keys to write and to delete.
// Nothing here dials the store, so the package tests without Postgres. The wiring
// is internal/controller/daemon.
package controller
