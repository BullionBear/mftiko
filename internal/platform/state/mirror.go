package state

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"

	"github.com/BullionBear/mftiko/internal/platform/kv"
)

// Mirror defaults.
const (
	DefaultMirrorPoll       = time.Second
	DefaultMirrorMinBackoff = 100 * time.Millisecond
	DefaultMirrorMaxBackoff = 5 * time.Second
)

// Entry is one key as the mirror last saw it.
type Entry struct {
	Key            string
	Value          []byte // shared with the mirror: do not modify
	CreateRevision int64
	ModRevision    int64
	Version        int64
}

// View is the prefix as of Rev: every key under it, and nothing else, as the store held them at that revision. Entries
// is a copy, O(keys) to make; the values it holds are shared and must not be modified.
type View struct {
	Rev     int64
	Entries map[string]Entry
}

// MirrorOptions tune a Mirror. The zero value takes the defaults.
type MirrorOptions struct {
	Poll       time.Duration   // how long to go without asking the store when nothing wakes the mirror; default 1s
	MinBackoff time.Duration   // first wait after a failure; default 100ms
	MaxBackoff time.Duration   // longest wait; default 5s
	Log        *zerolog.Logger // failures and relists; nil logs nothing
}

// MirrorStats counts what Run has done.
type MirrorStats struct {
	Lists  int // complete lists, the first one included; later ones follow a restore or a long absence
	Reads  int // reads of what changed since the last one
	Errors int // reads that failed
}

// Mirror keeps an in-memory copy of every key under one prefix (PROTOCOL §3.2 W4, E25-D006).
//
// Run lists the prefix, then asks for what changed after the copy's revision, whenever the store says that something
// did and every Poll anyway. Each answer is one snapshot of the store and is applied whole, so a view never shows half
// of a txn. A change can be missed for as long as a Poll and never for good. A key that changed twice between two reads
// is seen once, as it is now.
//
// The copy is listed again when what changed no longer tells what was deleted (the copy is older than the store
// remembers deletions), when the store has another ID (its database was restored, E25-D011), or when its revision went
// back.
//
// LastContact is when the last successful read was sent: the copy holds everything committed before then.
//
// Readers act level-triggered: Notify says that something changed, Snapshot or Take says what is there now.
// Notify and Take are for one consumer: Take consumes the set of changed keys. Safe for concurrent use; Run is
// called once.
type Mirror struct {
	r      Reader
	prefix string
	opt    MirrorOptions

	ran    atomic.Bool
	synced chan struct{}
	notify chan struct{}

	mu      sync.Mutex
	id      string // the store's, when the copy was listed
	rev     int64  // the revision entries are current as of; 0 until the first list
	revCh   chan struct{}
	contact time.Time
	entries map[string]Entry
	dirty   map[string]struct{}
	stats   MirrorStats
}

// NewMirror mirrors every key that starts with prefix, read through r. prefix must not be empty; end it with "/"
// unless sibling keys that share its spelling should be included.
func NewMirror(r Reader, prefix string, opt MirrorOptions) (*Mirror, error) {
	switch {
	case r == nil:
		return nil, fmt.Errorf("%w: mirror without a reader", ErrBadOptions)
	case prefix == "":
		return nil, fmt.Errorf("%w: mirror of an empty prefix", ErrBadOptions)
	case opt.Poll < 0 || opt.MinBackoff < 0 || opt.MaxBackoff < 0:
		return nil, fmt.Errorf("%w: negative mirror option", ErrBadOptions)
	}
	if opt.Poll == 0 {
		opt.Poll = DefaultMirrorPoll
	}
	if opt.MinBackoff == 0 {
		opt.MinBackoff = DefaultMirrorMinBackoff
	}
	if opt.MaxBackoff == 0 {
		opt.MaxBackoff = DefaultMirrorMaxBackoff
	}
	if opt.MaxBackoff < opt.MinBackoff {
		opt.MaxBackoff = opt.MinBackoff
	}
	return &Mirror{
		r:       r,
		prefix:  prefix,
		opt:     opt,
		synced:  make(chan struct{}),
		notify:  make(chan struct{}, 1),
		revCh:   make(chan struct{}),
		entries: map[string]Entry{},
		dirty:   map[string]struct{}{},
	}, nil
}

// Prefix is the mirrored prefix.
func (m *Mirror) Prefix() string { return m.prefix }

// Synced is closed once the first list has been applied. Before that the mirror is empty, which says nothing about
// the store: wait for it before acting on a view.
func (m *Mirror) Synced() <-chan struct{} { return m.synced }

// Notify receives a signal after the first list and after each later change. Signals coalesce: one pending signal
// covers every change before it.
func (m *Mirror) Notify() <-chan struct{} { return m.notify }

// Rev is the revision the copy is current as of; 0 before the first list. It only goes back when the store's history
// was replaced and the copy was listed again from it.
func (m *Mirror) Rev() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.rev
}

// WaitRev waits until the copy is current as of rev, for example a write's revision, or ctx ends.
func (m *Mirror) WaitRev(ctx context.Context, rev int64) error {
	for {
		m.mu.Lock()
		cur, ch := m.rev, m.revCh
		m.mu.Unlock()
		if cur >= rev {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// LastContact is a time such that the copy is known to hold everything committed before it. A consumer that must not
// act on stale state compares it with its own tolerance; while all is well it lags real time by up to a Poll. Zero
// before the first list.
func (m *Mirror) LastContact() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.contact
}

// Get is one key of the copy.
func (m *Mirror) Get(key string) (Entry, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[key]
	return e, ok
}

// Snapshot copies the current view.
func (m *Mirror) Snapshot() View {
	m.mu.Lock()
	defer m.mu.Unlock()
	return View{Rev: m.rev, Entries: maps.Clone(m.entries)}
}

// Take is Snapshot plus the keys put or deleted since the previous Take, sorted; it starts the next set. The keys
// are a hint for which objects to look at first: the view, not the list, is what a reconciler acts on.
func (m *Mirror) Take() (View, []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	changed := slices.Sorted(maps.Keys(m.dirty))
	clear(m.dirty)
	return View{Rev: m.rev, Entries: maps.Clone(m.entries)}, changed
}

// Stats counts lists, reads and failures so far.
func (m *Mirror) Stats() MirrorStats {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stats
}

// Run keeps the copy current until ctx is done, then returns ctx's error. Failures are retried with exponential
// backoff and jitter, never returned, except one: once the Store is closed, Run returns an error matching
// ErrStoreClosed.
func (m *Mirror) Run(ctx context.Context) error {
	if !m.ran.CompareAndSwap(false, true) {
		return fmt.Errorf("state: mirror %s: Run called twice", m.prefix)
	}
	// pause waits for d or, if wake is not nil, for that. It is false when Run is to return.
	pause := func(d time.Duration, wake <-chan struct{}) bool {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-t.C:
		case <-wake:
		case <-ctx.Done():
			return false
		case <-m.r.Done():
			return false
		}
		return true
	}
	backoff := m.opt.MinBackoff
	list := true
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		select {
		case <-m.r.Done():
			return fmt.Errorf("%w: mirror %s", ErrStoreClosed, m.prefix)
		default:
		}
		changed := m.r.Changed() // before the read: a change after the read wakes the next one
		sent := time.Now()
		var since int64
		if !list {
			since = m.Rev()
		}
		ch, err := m.r.Changes(ctx, m.prefix, kv.PrefixEnd(m.prefix), since)
		if err != nil {
			if ctx.Err() == nil {
				m.failed(err)
				pause(backoff/2+rand.N(backoff/2+1), nil) // jitter: [backoff/2, backoff]
				backoff = min(2*backoff, m.opt.MaxBackoff)
			}
			continue
		}
		backoff = m.opt.MinBackoff
		if list {
			m.replace(ch, sent)
			list = false
		} else if why := m.broken(ch); why != "" {
			if m.opt.Log != nil {
				m.opt.Log.Warn().Str("prefix", m.prefix).Str("why", why).Msg("mirror listing again")
			}
			list = true
			continue
		} else {
			m.apply(ch, sent)
		}
		pause(m.opt.Poll, changed)
	}
}

// broken says why ch does not continue the copy, or "".
func (m *Mirror) broken(ch *kv.Changes) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	switch {
	case ch.ID != m.id:
		return "another store"
	case ch.Revision < m.rev:
		return fmt.Sprintf("the revision went back from %d to %d", m.rev, ch.Revision)
	case ch.Compacted > m.rev:
		return fmt.Sprintf("deletions up to %d are forgotten, the copy is at %d", ch.Compacted, m.rev)
	}
	return ""
}

// replace swaps in a fresh list and marks every key that differs from the old copy. Entries are compared whole: after
// a restore, equal mod revisions say nothing.
func (m *Mirror) replace(ch *kv.Changes, sent time.Time) {
	entries := make(map[string]Entry, len(ch.Events))
	for _, ev := range ch.Events {
		entries[ev.Key] = entryOf(ev)
	}
	m.mu.Lock()
	changed := m.stats.Lists == 0 // the first list signals even when the prefix is empty
	for k, e := range entries {
		if old, ok := m.entries[k]; !ok || !sameEntry(old, e) {
			m.dirty[k] = struct{}{}
			changed = true
		}
	}
	for k := range m.entries {
		if _, ok := entries[k]; !ok {
			m.dirty[k] = struct{}{}
			changed = true
		}
	}
	m.entries, m.id = entries, ch.ID
	m.moved(ch.Revision, sent)
	m.stats.Lists++
	first := m.stats.Lists == 1
	m.mu.Unlock()
	if first {
		close(m.synced)
	}
	if changed {
		m.signal()
	}
}

// apply takes in what changed after the copy's revision.
func (m *Mirror) apply(ch *kv.Changes, sent time.Time) {
	m.mu.Lock()
	for _, ev := range ch.Events {
		if ev.Deleted {
			if _, ok := m.entries[ev.Key]; !ok {
				continue // it came and went between two reads
			}
			delete(m.entries, ev.Key)
		} else {
			m.entries[ev.Key] = entryOf(ev)
		}
		m.dirty[ev.Key] = struct{}{}
	}
	m.moved(ch.Revision, sent)
	m.stats.Reads++
	m.mu.Unlock()
	if len(ch.Events) > 0 {
		m.signal()
	}
}

// moved is the copy being current as of rev, by a read sent at sent. Called with m.mu held.
func (m *Mirror) moved(rev int64, sent time.Time) {
	m.contact = sent
	if rev == m.rev {
		return
	}
	m.rev = rev
	close(m.revCh)
	m.revCh = make(chan struct{})
}

func (m *Mirror) signal() {
	select {
	case m.notify <- struct{}{}:
	default:
	}
}

func (m *Mirror) failed(err error) {
	m.mu.Lock()
	m.stats.Errors++
	m.mu.Unlock()
	if m.opt.Log != nil {
		m.opt.Log.Warn().Err(err).Str("prefix", m.prefix).Msg("mirror retrying")
	}
}

func sameEntry(a, b Entry) bool {
	return a.ModRevision == b.ModRevision && a.CreateRevision == b.CreateRevision && a.Version == b.Version && bytes.Equal(a.Value, b.Value)
}

func entryOf(ev kv.Event) Entry {
	return Entry{Key: ev.Key, Value: ev.Value, CreateRevision: ev.CreateRevision, ModRevision: ev.ModRevision, Version: ev.Version}
}
