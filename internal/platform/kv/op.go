package kv

import "errors"

// KeyValue is one key as the store holds it.
type KeyValue struct {
	Key            string
	Value          []byte
	CreateRevision int64 // the revision that created it, since it was last absent
	ModRevision    int64 // the revision that last put it
	Version        int64 // 1 when created, plus 1 with each put
}

// Op is one operation of a Txn: OpPut, OpDelete or OpGet.
type Op struct {
	kind     opKind
	key, end string // end is "" for one key
	val      []byte
}

type opKind string

const (
	opPut    opKind = "put"
	opDelete opKind = "delete"
	opGet    opKind = "get"
)

// OpOption widens a get or a delete.
type OpOption func(*Op)

// WithPrefix makes it every key that starts with the key.
func WithPrefix() OpOption { return func(o *Op) { o.end = PrefixEnd(o.key) } }

// WithRange makes it every key in [key, end).
func WithRange(end string) OpOption { return func(o *Op) { o.end = end } }

// OpPut puts val at key.
func OpPut(key, val string) Op { return Op{kind: opPut, key: key, val: []byte(val)} }

// OpDelete deletes key, or a range. A key that is not there is no change.
func OpDelete(key string, opts ...OpOption) Op { return newOp(opDelete, key, opts) }

// OpGet reads key, or a range, within a Txn.
func OpGet(key string, opts ...OpOption) Op { return newOp(opGet, key, opts) }

func newOp(kind opKind, key string, opts []OpOption) Op {
	o := Op{kind: kind, key: key}
	for _, f := range opts {
		f(&o)
	}
	return o
}

// Key is the key, or the start of the range.
func (o Op) Key() string { return o.key }

// RangeEnd is the end of the range, "" for one key.
func (o Op) RangeEnd() string { return o.end }

// Value is what a put writes.
func (o Op) Value() []byte { return o.val }

func (o Op) IsPut() bool    { return o.kind == opPut }
func (o Op) IsDelete() bool { return o.kind == opDelete }
func (o Op) IsGet() bool    { return o.kind == opGet }

// PrefixEnd is the first key after every key that starts with prefix. prefix must end in an ASCII character, as every
// prefix of PROTOCOL §3.1 does; the end is text, like the keys.
func PrefixEnd(prefix string) string {
	if prefix == "" || prefix[len(prefix)-1] >= 0x7f {
		panic("kv: a prefix ends in an ASCII character")
	}
	return prefix[:len(prefix)-1] + string(rune(prefix[len(prefix)-1]+1))
}

// Cmp is one condition of a Txn. A key that is not there has revisions and version 0, and no value: no comparison with
// its value holds.
type Cmp struct {
	key    string
	target cmpTarget
	op     string
	num    int64
	val    []byte
}

type cmpTarget string

const (
	cmpCreate  cmpTarget = "create"
	cmpMod     cmpTarget = "mod"
	cmpVersion cmpTarget = "version"
	cmpValue   cmpTarget = "value"
)

// Key is the key compared.
func (c Cmp) Key() string { return c.key }

// CreateRevision compares the revision key was created at: Compare(CreateRevision(key), "=", 0) is "key is not there".
func CreateRevision(key string) Cmp { return Cmp{key: key, target: cmpCreate} }

// ModRevision compares the revision key was last put at.
func ModRevision(key string) Cmp { return Cmp{key: key, target: cmpMod} }

// Version compares how often key was put since it was created.
func Version(key string) Cmp { return Cmp{key: key, target: cmpVersion} }

// Value compares the bytes of key.
func Value(key string) Cmp { return Cmp{key: key, target: cmpValue} }

// Compare completes c. op is "=", "!=", "<" or ">". v is an integer for the revisions and the version, a string for the
// value; anything else is a mistake in the program and panics.
func Compare(c Cmp, op string, v any) Cmp {
	switch op {
	case "=", "<", ">":
		c.op = op
	case "!=":
		c.op = "<>"
	default:
		panic("kv: unknown comparison " + op)
	}
	switch v := v.(type) {
	case int64:
		c.num = v
	case int:
		c.num = int64(v)
	case string:
		if c.target != cmpValue {
			panic("kv: a revision is compared with an integer")
		}
		c.val = []byte(v)
		return c
	default:
		panic("kv: compare with neither an integer nor a string")
	}
	if c.target == cmpValue {
		panic("kv: a value is compared with a string")
	}
	return c
}

// Errors of the store. Everything else is the connection's or Postgres's own.
var (
	// ErrFenced: the lease is not held at the writer's epoch. Another process took over, or the lease ran out.
	ErrFenced = errors.New("kv: the lease is not held at this epoch")
	// ErrDenied: the role may not read or write that (E25-D009).
	ErrDenied = errors.New("kv: permission denied")
	// ErrClosed: the Client was closed.
	ErrClosed = errors.New("kv: closed")
	// ErrBadDSN hides why a DSN does not parse: the reason can quote it, and it holds a password.
	ErrBadDSN = errors.New("kv: not a valid Postgres connection string")
)
