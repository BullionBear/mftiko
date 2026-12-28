package daemon

import (
	"context"
	"errors"
	"sync"

	"github.com/rs/zerolog"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/BullionBear/mftiko/internal/platform/state"
)

// queue is the write path (E13-D013). Writes run on one goroutine, one at a time, in the order accepted.
//
// submit waits for the write's result. post does not: the reconcile loop posts what a round derived and goes on, so a
// write that hangs does not hold the loop (E13-D037). A posted key that is still queued is replaced by the newer value in
// place, and one equal to the write in flight is dropped, so a store that is stuck queues at most one write per key. One
// equal to what this term last wrote is dropped too until the view has read the store up to that write's revision: before
// then the round is deciding from a view that does not show it yet (E13-D008, E13-D037).
type queue struct {
	term *state.Term
	log  zerolog.Logger

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{} // the goroutine has returned

	ch   chan request
	kick chan struct{} // a post is waiting; capacity 1

	mu      sync.Mutex
	order   []string           // posted keys, oldest first
	posted  map[string]request // by key; result is nil
	running *request           // the posted write in flight
	wrote   map[string]written // by key: this term's last write the view may not show yet
}

type written struct {
	req request
	rev int64 // the revision the write committed at
}

type request struct {
	ctx    context.Context
	key    string
	val    string
	del    bool
	result chan error
}

func newQueue(term *state.Term, log zerolog.Logger) *queue {
	ctx, cancel := context.WithCancel(context.Background())
	q := &queue{
		term: term, log: log, ctx: ctx, cancel: cancel, done: make(chan struct{}),
		ch: make(chan request), kick: make(chan struct{}, 1),
		posted: map[string]request{}, wrote: map[string]written{},
	}
	go q.loop()
	return q
}

// stop rejects new writes and waits until the goroutine has returned. A call in flight unblocks because the term is
// closed first.
func (q *queue) stop() {
	q.cancel()
	<-q.done
}

func (q *queue) submit(ctx context.Context, key, val string, del bool) error {
	if err := q.term.Err(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	req := request{ctx: ctx, key: key, val: val, del: del, result: make(chan error, 1)}
	select {
	case q.ch <- req:
	case <-ctx.Done():
		return ctx.Err()
	case <-q.ctx.Done():
		return q.doneErr()
	case <-q.term.Done():
		return q.term.Err()
	}
	select {
	case err := <-req.result:
		return err
	case <-ctx.Done():
		return q.prefer(ctx.Err(), req.result)
	case <-q.ctx.Done():
		return q.prefer(q.doneErr(), req.result)
	case <-q.term.Done():
		return q.prefer(q.term.Err(), req.result)
	}
}

// post queues a write and returns without waiting for it. The write's error is
// logged by the goroutine, not returned. Rounds derive again from the view, so
// a failed write is posted again by a later round that still wants it
// (E13-D037).
//
// seen is the revision of the round's view.
func (q *queue) post(ctx context.Context, key, val string, del bool, seen int64) {
	if q.term.Err() != nil || ctx.Err() != nil {
		return
	}
	req := request{ctx: ctx, key: key, val: val, del: del}
	q.mu.Lock()
	for k, w := range q.wrote {
		if w.rev <= seen {
			delete(q.wrote, k)
		}
	}
	last, unseen := q.wrote[key]
	switch _, queued := q.posted[key]; {
	case queued:
		q.posted[key] = req
	case q.running != nil && q.running.same(req):
	case unseen && last.req.same(req):
	default:
		q.order = append(q.order, key)
		q.posted[key] = req
	}
	q.mu.Unlock()
	select {
	case q.kick <- struct{}{}:
	default:
	}
}

func (r request) same(o request) bool { return r.key == o.key && r.val == o.val && r.del == o.del }

// next takes the oldest posted write and marks it in flight.
func (q *queue) next() (request, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.order) == 0 {
		return request{}, false
	}
	key := q.order[0]
	q.order = q.order[1:]
	req := q.posted[key]
	delete(q.posted, key)
	q.running = &req
	return req, true
}

// finished clears the write in flight. rev is where it committed, or 0 when
// it failed.
func (q *queue) finished(rev int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if rev != 0 {
		q.wrote[q.running.key] = written{req: *q.running, rev: rev}
	} else {
		delete(q.wrote, q.running.key)
	}
	q.running = nil
}

// prefer returns a finished write's error when the worker already has one.
func (q *queue) prefer(fallback error, result <-chan error) error {
	select {
	case err := <-result:
		return err
	default:
		return fallback
	}
}

func (q *queue) doneErr() error {
	if err := q.term.Err(); err != nil {
		return err
	}
	return context.Canceled
}

// loop runs the writes. Posted writes go first, oldest first; a submit waits for at most one round's worth of them.
// Posted writes still queued when the queue stops are dropped: no caller waits for them.
func (q *queue) loop() {
	defer close(q.done)
	for {
		if q.ctx.Err() == nil {
			if req, ok := q.next(); ok {
				rev, _ := q.exec(req)
				q.finished(rev)
				continue
			}
		}
		select {
		case <-q.ctx.Done():
			return // a submit that races with this is unblocked by watching q.ctx
		case req := <-q.ch:
			_, err := q.exec(req)
			req.result <- err
		case <-q.kick:
		}
	}
}

// exec runs one write behind the writer condition and returns the revision
// it committed at.
func (q *queue) exec(req request) (int64, error) {
	if err := req.ctx.Err(); err != nil {
		return 0, err
	}
	if err := q.term.Err(); err != nil {
		return 0, err
	}
	op := clientv3.OpPut(req.key, req.val)
	if req.del {
		op = clientv3.OpDelete(req.key)
	}
	resp, err := q.term.Txn(req.ctx, nil, []clientv3.Op{op}, nil)
	if err != nil {
		if !quiet(err) {
			q.log.Warn().Err(err).Str("key", req.key).Msg("write")
		}
		return 0, err
	}
	return resp.Header.Revision, nil
}

// quiet is an error the term ending or the caller canceling already explains.
func quiet(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, state.ErrSuperseded) ||
		errors.Is(err, state.ErrSessionLost) || errors.Is(err, state.ErrClosed)
}
