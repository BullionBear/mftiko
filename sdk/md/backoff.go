package md

import "time"

// Contract is the C5 contract of an MD worker (PROTOCOL §13.4).
const Contract = "mdctl.v1"

// Contracts is what an MD worker's Hello and artifact list (PROTOCOL §13.2, §13.3).
func Contracts() []string { return []string{"worker.v1", Contract, "md.v1"} }

// Backoff is how long to wait before the next dial. connected means that the attempt that just finished had a
// connection, so the next dial is immediate and the failures start over. A failed dial waits base, then twice the
// previous wait, up to limit. Zero is 1 s and 30 s. A negative base never waits.
func Backoff(wait time.Duration, connected bool, base, limit time.Duration) time.Duration {
	if connected || base < 0 {
		return 0
	}
	if base == 0 {
		base = time.Second
	}
	if limit <= 0 {
		limit = 30 * time.Second
	}
	limit = max(limit, base)
	if wait <= 0 {
		return base
	}
	n := wait * 2
	if n <= wait || n > limit {
		return limit
	}
	return n
}
