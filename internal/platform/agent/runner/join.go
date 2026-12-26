package runner

import (
	"sync"
	"time"

	"github.com/BullionBear/mftiko/internal/platform/state"
)

// Joined is several mirrors as one Source, for an agent that plans from more than its demand: the accounts sealed
// to its instance. Any of them changing is a reason to plan again. Their prefixes must not overlap.
type Joined struct {
	srcs   []Source
	synced chan struct{}
	notify chan struct{}
}

// Join combines srcs. The first is the demand. Run has to be started.
func Join(srcs ...Source) *Joined {
	return &Joined{srcs: srcs, synced: make(chan struct{}), notify: make(chan struct{}, 1)}
}

// Run passes the mirrors' notifications on, until done.
func (s *Joined) Run(done <-chan struct{}) {
	var wg sync.WaitGroup
	for _, src := range s.srcs {
		wg.Go(func() {
			for {
				select {
				case <-done:
					return
				case <-src.Notify():
				}
				select {
				case s.notify <- struct{}{}:
				default:
				}
			}
		})
	}
	wg.Go(func() {
		for _, src := range s.srcs {
			select {
			case <-src.Synced():
			case <-done:
				return
			}
		}
		close(s.synced)
	})
	wg.Wait()
}

func (s *Joined) Synced() <-chan struct{} { return s.synced }
func (s *Joined) Notify() <-chan struct{} { return s.notify }

// Snapshot is every prefix. Rev is the newest one's: the runner only reports it.
func (s *Joined) Snapshot() state.View {
	out := state.View{Entries: map[string]state.Entry{}}
	for _, src := range s.srcs {
		v := src.Snapshot()
		out.Rev = max(out.Rev, v.Rev)
		for k, e := range v.Entries {
			out.Entries[k] = e
		}
	}
	return out
}

// LastContact is the oldest one: the copy is only as fresh as its stalest part.
func (s *Joined) LastContact() time.Time {
	var at time.Time
	for i, src := range s.srcs {
		if c := src.LastContact(); i == 0 || c.Before(at) {
			at = c
		}
	}
	return at
}
