package kv

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

// CallTimeout bounds a call, connecting included, whose context allows longer. The store answers in milliseconds; an
// address that swallows packets answers never.
const CallTimeout = 5 * time.Second

const (
	defaultMaxConns = 4
	keepAlive       = 10 * time.Second // of an idle connection's TCP
)

// Options tune a Client. The zero value is production's.
type Options struct {
	MaxConns int32           // connections for reads and writes; 0 is 4. One more renews leases, one listens.
	Log      *zerolog.Logger // the listener's failures; nil logs nothing

	minBackoff, maxBackoff time.Duration // the listener's; tests shorten them
}

// Client is this process's connection to the store. It connects when it is first used and again whenever it has to; a
// store that is away fails the calls made meanwhile (Unavailable). Safe for concurrent use.
type Client struct {
	pool  *pgxpool.Pool
	lease *pgxpool.Pool // one connection that nothing else can keep busy: a renewal that waits loses the term
	opt   Options

	ctx    context.Context // ends with Close
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu        sync.Mutex
	bell      chan struct{} // closed at the next wake-up; nil while nobody waits for one
	listening bool
}

// Open parses dsn and makes a Client. It does not connect.
func Open(dsn string, opt Options) (*Client, error) {
	if opt.MaxConns <= 0 {
		opt.MaxConns = defaultMaxConns
	}
	if opt.minBackoff <= 0 {
		opt.minBackoff = 100 * time.Millisecond
	}
	if opt.maxBackoff < opt.minBackoff {
		opt.maxBackoff = max(5*time.Second, opt.minBackoff)
	}
	open := func(conns int32) (*pgxpool.Pool, error) {
		cfg, err := pgxpool.ParseConfig(dsn)
		if err != nil {
			return nil, ErrBadDSN
		}
		cfg.MaxConns = conns
		cfg.MinConns = 0
		cfg.ConnConfig.ConnectTimeout = CallTimeout
		cfg.ConnConfig.DialFunc = (&net.Dialer{KeepAlive: keepAlive}).DialContext
		if cfg.ConnConfig.RuntimeParams["application_name"] == "" {
			cfg.ConnConfig.RuntimeParams["application_name"] = "mftiko"
		}
		return pgxpool.NewWithConfig(context.Background(), cfg)
	}
	pool, err := open(opt.MaxConns)
	if err != nil {
		return nil, err
	}
	lease, err := open(1)
	if err != nil {
		pool.Close()
		return nil, err
	}
	c := &Client{pool: pool, lease: lease, opt: opt}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	return c, nil
}

// Close ends the listener and the connections. Calls in flight fail, later ones return ErrClosed.
func (c *Client) Close() {
	c.cancel()
	c.wg.Wait()
	c.pool.Close()
	c.lease.Close()
}

// Done is closed once Close was called.
func (c *Client) Done() <-chan struct{} { return c.ctx.Done() }

// Querier is a pool, a connection or a transaction.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// call runs f with a bounded context that also ends with the Client.
func (c *Client) call(ctx context.Context, q Querier, f func(ctx context.Context, q Querier) error) error {
	if c.ctx.Err() != nil {
		return ErrClosed
	}
	ctx, cancel := context.WithTimeout(ctx, CallTimeout)
	defer cancel()
	defer context.AfterFunc(c.ctx, cancel)()
	err := f(ctx, q)
	if err != nil && c.ctx.Err() != nil {
		return ErrClosed
	}
	return err
}

// GetResponse is a Get's answer.
type GetResponse struct {
	Revision int64 // the store's, when it was read
	Kvs      []*KeyValue
}

// Get reads key, or a range (WithPrefix, WithRange), sorted.
func (c *Client) Get(ctx context.Context, key string, opts ...OpOption) (*GetResponse, error) {
	op := OpGet(key, opts...)
	ch, err := c.Changes(ctx, op.key, op.end, 0)
	if err != nil {
		return nil, err
	}
	resp := &GetResponse{Revision: ch.Revision, Kvs: make([]*KeyValue, len(ch.Events))}
	for i := range ch.Events {
		resp.Kvs[i] = &ch.Events[i].KeyValue
	}
	slices.SortFunc(resp.Kvs, func(a, b *KeyValue) int { return cmp.Compare(a.Key, b.Key) })
	return resp, nil
}

// Changes is what happened to a range after a revision.
type Changes struct {
	ID        string  // the store's; another one is another history
	Revision  int64   // the store's, when it was read: a copy with these events is current as of it
	Compacted int64   // deletions up to here are forgotten
	Events    []Event // one per key: its latest state only, in no order
}

// Event is a key's state: put, or deleted (then only Key and ModRevision mean anything).
type Event struct {
	KeyValue
	Deleted bool
}

// Changes reads what changed in [key, end), or at key alone when end is "", after revision since. since 0 lists what is
// there. The answer is one snapshot, so it never holds half of a Txn. When since is below Compacted, or the ID is
// another than before, the events do not tell what was deleted: list again.
func (c *Client) Changes(ctx context.Context, key, end string, since int64) (*Changes, error) {
	var out *Changes
	err := c.call(ctx, c.pool, func(ctx context.Context, q Querier) error {
		rows, err := q.Query(ctx, `SELECT r_id::text, r_rev, r_compacted, r_key, r_value, coalesce(r_create_rev, 0), coalesce(r_mod_rev, 0), coalesce(r_version, 0), r_deleted
FROM cp.read($1, $2, $3)`, key, end, since)
		if err != nil {
			return err
		}
		defer rows.Close()
		out = &Changes{}
		for rows.Next() {
			var ev Event
			var k *string
			if err := rows.Scan(&out.ID, &out.Revision, &out.Compacted, &k, &ev.Value, &ev.CreateRevision, &ev.ModRevision, &ev.Version, &ev.Deleted); err != nil {
				return err
			}
			if k == nil {
				continue
			}
			ev.Key = *k
			out.Events = append(out.Events, ev)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, wrap("read "+key, err)
	}
	return out, nil
}

// Fence conditions a Txn on a lease: Inst's must be held at Epoch.
type Fence struct {
	Inst  string
	Epoch int64
}

// Txn is If(If) Then(Then) Else(Else), as one statement and at one revision.
type Txn struct {
	Fence *Fence // nil for the owner's writes that no lease guards (the API server's, W10); others are refused without one
	If    []Cmp  // all of them must hold
	Then  []Op
	Else  []Op
}

// TxnResponse is a Txn's answer.
type TxnResponse struct {
	Succeeded bool  // If held, so Then was done
	Revision  int64 // the Txn's own if it changed anything, else the store's
	kvs       map[int][]*KeyValue
}

// Kvs is what the i-th op of the branch that was done, a get, returned.
func (r *TxnResponse) Kvs(i int) []*KeyValue { return r.kvs[i] }

// Txn runs t.
func (c *Client) Txn(ctx context.Context, t Txn) (*TxnResponse, error) {
	var out *TxnResponse
	err := c.call(ctx, c.pool, func(ctx context.Context, q Querier) (err error) {
		out, err = t.In(ctx, q)
		return err
	})
	if err != nil {
		return nil, wrap("txn", err)
	}
	return out, nil
}

// In runs t on q, a transaction of the caller's that it then commits with its own rows. Make it the last statement that
// can wait: every other writer of the store waits from here until the commit. The isolation level must be READ COMMITTED.
func (t Txn) In(ctx context.Context, q Querier) (*TxnResponse, error) {
	var (
		inst               *string
		epoch              *int64
		cKey, cTarget, cOp = make([]string, len(t.If)), make([]string, len(t.If)), make([]string, len(t.If))
		cNum, cVal         = make([]int64, len(t.If)), make([][]byte, len(t.If))
		n                  = len(t.Then) + len(t.Else)
		oThen              = make([]bool, 0, n)
		oKind, oKey, oEnd  = make([]string, 0, n), make([]string, 0, n), make([]string, 0, n)
		oVal               = make([][]byte, 0, n)
		add                = func(then bool, ops []Op) {
			for _, op := range ops {
				oThen, oKind, oKey, oEnd, oVal = append(oThen, then), append(oKind, string(op.kind)), append(oKey, op.key), append(oEnd, op.end), append(oVal, op.val)
			}
		}
	)
	if t.Fence != nil {
		inst, epoch = &t.Fence.Inst, &t.Fence.Epoch
	}
	for i, c := range t.If {
		if c.op == "" {
			return nil, fmt.Errorf("kv: compare %d of %s has no comparison: use Compare", i, c.key)
		}
		cKey[i], cTarget[i], cOp[i], cNum[i], cVal[i] = c.key, string(c.target), c.op, c.num, c.val
	}
	add(true, t.Then)
	add(false, t.Else)
	rows, err := q.Query(ctx, `SELECT r_op, r_ok, r_rev, r_key, r_value, r_create_rev, r_mod_rev, r_version
FROM cp.txn($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)`,
		inst, epoch, cKey, cTarget, cOp, cNum, cVal, oThen, oKind, oKey, oEnd, oVal)
	if err != nil {
		return nil, mapped(err)
	}
	defer rows.Close()
	out := &TxnResponse{kvs: map[int][]*KeyValue{}}
	for rows.Next() {
		var op int
		var kv KeyValue
		var key *string
		if err := rows.Scan(&op, &out.Succeeded, &out.Revision, &key, &kv.Value, &kv.CreateRevision, &kv.ModRevision, &kv.Version); err != nil {
			return nil, mapped(err)
		}
		if op == 0 {
			continue
		}
		if op--; !out.Succeeded {
			op -= len(t.Then)
		}
		kv.Key = *key
		out.kvs[op] = append(out.kvs[op], &kv)
	}
	if err := rows.Err(); err != nil {
		return nil, mapped(err)
	}
	return out, nil
}

// Put puts one key with no fence and no condition, as the owner may. Tests and operators' tools use it.
func (c *Client) Put(ctx context.Context, key, val string) (*TxnResponse, error) {
	return c.Txn(ctx, Txn{Then: []Op{OpPut(key, val)}})
}

// Delete deletes a key or a range, as Put puts.
func (c *Client) Delete(ctx context.Context, key string, opts ...OpOption) (*TxnResponse, error) {
	return c.Txn(ctx, Txn{Then: []Op{OpDelete(key, opts...)}})
}

// wrap says what failed. mapped's errors stay recognisable.
func wrap(what string, err error) error { return fmt.Errorf("kv: %s: %w", what, mapped(err)) }

// mapped turns the store's own refusals into this package's errors.
func mapped(err error) error {
	var pg *pgconn.PgError
	if !errors.As(err, &pg) || errors.Is(err, ErrFenced) || errors.Is(err, ErrDenied) {
		return err
	}
	switch pg.Code {
	case "CP001":
		return fmt.Errorf("%w: %s", ErrFenced, pg.Message)
	case "42501":
		return fmt.Errorf("%w: %s", ErrDenied, pg.Message)
	}
	return err
}

// Unavailable reports that err is the store being away, slow or shutting down, and not an answer of its. The call may
// have taken effect all the same.
func Unavailable(err error) bool {
	if err == nil {
		return false
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		switch pg.Code {
		case "57P01", "57P02", "57P03", "57P05", // shutting down, crashed, starting up, idle session
			"53300", // too many connections
			"57014", // statement_timeout
			"55P03": // lock_timeout
			return true
		}
		return len(pg.Code) == 5 && pg.Code[:2] == "08"
	}
	var ce *pgconn.ConnectError
	var ne net.Error
	return errors.As(err, &ce) || errors.As(err, &ne) || pgconn.SafeToRetry(err) || pgconn.Timeout(err) ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, net.ErrClosed) || errors.Is(err, ErrClosed)
}
