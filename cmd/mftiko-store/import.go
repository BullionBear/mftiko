package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/BullionBear/mftiko/internal/platform/kv"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// dump is what etcdctl get -w json prints. Keys and values are base64.
type dump struct {
	Header struct {
		Revision int64 `json:"revision"`
	} `json:"header"`
	Kvs []struct {
		Key            []byte `json:"key"`
		Value          []byte `json:"value"`
		CreateRevision int64  `json:"create_revision"`
		ModRevision    int64  `json:"mod_revision"`
		Version        int64  `json:"version"`
	} `json:"kvs"`
	More  bool  `json:"more"`
	Count int64 `json:"count"`
}

// contents is what several dumps add up to.
type contents struct {
	revision int64
	kvs      []*kv.KeyValue
	epochs   map[string]int64
	kinds    map[string]int // plane/kind -> keys, for the summary
	dropped  int            // keys only etcd's elections needed
}

func runImport(ctx context.Context, e env, args []string) error {
	var apply bool
	files, err := flags("import", "[-apply] DUMP...", -1, args, func(fs *flag.FlagSet) {
		fs.BoolVar(&apply, "apply", false, "write it; without this, only check")
	})
	if err != nil {
		return err
	}
	c := contents{epochs: map[string]int64{}, kinds: map[string]int{}}
	from := map[string]string{}
	for _, path := range files {
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if err := c.add(path, b, from); err != nil {
			return err
		}
	}
	for _, kind := range slices.Sorted(maps.Keys(c.kinds)) {
		e.printf("%6d %s\n", c.kinds[kind], kind)
	}
	e.printf("%6d keys in all, at revision %d\n%6d instances with an epoch\n%6d election and writer keys left out\n",
		len(c.kvs), c.revision, len(c.epochs), c.dropped)
	if !apply {
		e.printf("checked, nothing written: run it again with -apply\n")
		return nil
	}
	conn, err := e.connect()
	if err != nil {
		return err
	}
	var pending int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM session_records WHERE state = 'pending'`).Scan(&pending); err != nil {
		return err
	}
	if pending > 0 {
		return fmt.Errorf("%d rows of session_records are pending: the release before this one wrote a session's record before its spec, "+
			"and only its API server can say what became of these. Start that again, wait until none is left (two minutes at most), stop it and dump again", pending)
	}
	if err := kv.Load(ctx, conn, c.revision, c.kvs, c.epochs); err != nil {
		if errors.Is(err, kv.ErrNotEmpty) {
			return fmt.Errorf("%w: something has written to it already, or it was imported before", err)
		}
		return err
	}
	e.printf("imported\n")
	return nil
}

// add takes one dump in. from remembers which file each key came from.
func (c *contents) add(path string, b []byte, from map[string]string) error {
	var d dump
	if err := json.Unmarshal(b, &d); err != nil {
		return fmt.Errorf("%s: not the output of etcdctl get -w json: %w", path, err)
	}
	if d.Header.Revision <= 0 {
		return fmt.Errorf("%s: no revision: not the output of etcdctl get -w json", path)
	}
	if d.More || d.Count != int64(len(d.Kvs)) {
		return fmt.Errorf("%s: %d of %d keys: dump without --limit", path, len(d.Kvs), d.Count)
	}
	c.revision = max(c.revision, d.Header.Revision)
	for _, k := range d.Kvs {
		key := string(k.Key)
		plane, inst, kind, err := describe(key)
		if err != nil {
			return fmt.Errorf("%s: %w: delete it from etcd if it is nothing, and dump again", path, err)
		}
		switch kind {
		case "election", "writer":
			c.dropped++
			continue
		case "agent":
			return fmt.Errorf("%s: %s of %s is running: stop every agent, the controller and the API, wait for its record to go (the lease, 15 seconds), and dump again",
				path, plane, inst)
		}
		if other, dup := from[key]; dup {
			return fmt.Errorf("%s: %s is in %s too", path, key, other)
		}
		from[key] = path
		if kind == "epoch" {
			epoch, err := strconv.ParseInt(string(k.Value), 10, 64)
			if err != nil || epoch <= 0 || len(k.Value) != 20 {
				return fmt.Errorf("%s: %s holds %q, not an epoch", path, key, k.Value)
			}
			c.epochs[inst] = epoch
			continue
		}
		c.kinds[plane+" "+kind]++
		c.kvs = append(c.kvs, &kv.KeyValue{
			Key: key, Value: k.Value, CreateRevision: k.CreateRevision, ModRevision: k.ModRevision, Version: k.Version,
		})
	}
	return nil
}

// describe names what a key of PROTOCOL §3.1 is. Another key is an error: to leave it out unasked could lose something.
func describe(key string) (plane, inst, kind string, err error) {
	if inst, ok := state.RetiredInstance(key); ok {
		return "instance", inst, "retired", nil
	}
	p, inst, err := state.Owner(key)
	if err != nil {
		return "", "", "", fmt.Errorf("%q is no key of the control plane", key)
	}
	rest := strings.TrimPrefix(key, state.Root+"/"+string(p)+"/"+inst+"/")
	kind, sub, _ := strings.Cut(rest, "/")
	exact := []string{"epoch", "writer", "agent"}
	var prefixes []string
	switch p {
	case state.PlaneCtl:
		prefixes = []string{"election"}
	case state.PlaneSTS:
		prefixes = []string{"election", "worker", "incarnation", "demand", "spec", "status"}
	case state.PlaneMD:
		prefixes = []string{"election", "worker", "incarnation", "demand", "ack", "selector", "placement"}
	case state.PlaneTD:
		prefixes = []string{"election", "worker", "incarnation", "demand", "ack", "account", "scope"}
		exact = append(exact, "pubkey")
	}
	if (sub == "" && rest == kind && slices.Contains(exact, kind)) || (sub != "" && slices.Contains(prefixes, kind)) {
		return string(p), inst, kind, nil
	}
	return "", "", "", fmt.Errorf("%q is no key of the control plane", key)
}
