package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	sessionv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1"
	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/internal/platform/kv"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// read is key, or everything under it if it ends in "/", on the connection the command has.
func read(ctx context.Context, conn *pgx.Conn, key string) ([]*kv.KeyValue, error) {
	op := kv.OpGet(key)
	if strings.HasSuffix(key, "/") {
		op = kv.OpGet(key, kv.WithPrefix())
	}
	resp, err := kv.Txn{Then: []kv.Op{op}}.In(ctx, conn)
	if err != nil {
		return nil, err
	}
	return resp.Kvs(0), nil
}

func runGet(ctx context.Context, e env, args []string) error {
	var keys bool
	rest, err := flags("get", "[-keys] KEY|PREFIX/", 1, args, func(fs *flag.FlagSet) {
		fs.BoolVar(&keys, "keys", false, "print the keys only")
	})
	if err != nil {
		return err
	}
	conn, err := e.connect()
	if err != nil {
		return err
	}
	kvs, err := read(ctx, conn, rest[0])
	if err != nil {
		return err
	}
	enc := json.NewEncoder(e.out)
	enc.SetEscapeHTML(false)
	for _, k := range kvs {
		if keys {
			e.printf("%s\n", k.Key)
			continue
		}
		if err := enc.Encode(struct {
			Key            string `json:"key"`
			CreateRevision int64  `json:"create_revision"`
			ModRevision    int64  `json:"mod_revision"`
			Version        int64  `json:"version"`
			Value          any    `json:"value"`
		}{k.Key, k.CreateRevision, k.ModRevision, k.Version, show(k)}); err != nil {
			return err
		}
	}
	if len(kvs) == 0 {
		return fmt.Errorf("nothing at %s", rest[0])
	}
	return nil
}

// show is a value as JSON: the message its key holds (PROTOCOL §3.1), or text.
func show(k *kv.KeyValue) any {
	m := message(k.Key)
	if m == nil {
		return string(k.Value)
	}
	if err := proto.Unmarshal(k.Value, m); err != nil {
		return "unreadable: " + err.Error()
	}
	if a, ok := m.(*statev1.Account); ok {
		a.SealedCredentials = nil
	}
	b, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(m)
	if err != nil {
		return "unreadable: " + err.Error()
	}
	return json.RawMessage(b)
}

func message(key string) proto.Message {
	p, inst, err := state.Owner(key)
	if err != nil {
		return nil
	}
	rest := strings.TrimPrefix(key, state.Root+"/"+string(p)+"/"+inst+"/")
	kind, _, _ := strings.Cut(rest, "/")
	switch kind {
	case "agent":
		return &statev1.AgentRecord{}
	case "worker":
		return &statev1.WorkerStatus{}
	case "spec":
		return &sessionv1.SessionSpec{}
	case "status":
		return &statev1.SessionStatus{}
	case "account":
		return &statev1.Account{}
	case "demand":
		if p == state.PlaneSTS {
			return &statev1.SessionDemand{}
		}
		return &statev1.DemandEntry{}
	case "ack":
		return &statev1.EntryStatus{}
	case "selector":
		return &statev1.SelectorState{}
	case "placement":
		return &statev1.Placement{}
	}
	return nil // pubkey, scope, incarnation, retired: text
}
