package runner

import (
	"context"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/BullionBear/mftiko/internal/platform/sealbox"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// PublishPubkey writes pub to /{plane}/{inst}/pubkey when the stored value does not parse to the same key (E21-D004,
// E21-D035). A value that parses equal, including a trailing newline, is left alone. The put carries no lease:
// Term.Put does not attach one.
func PublishPubkey(ctx context.Context, r interface {
	Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error)
}, w interface {
	Put(ctx context.Context, key, val string, opts ...clientv3.OpOption) error
}, plane state.Plane, inst string, pub sealbox.PublicKey) error {
	key := state.PubkeyKey(plane, inst)
	resp, err := r.Get(ctx, key)
	if err != nil {
		return err
	}
	if resp != nil && len(resp.Kvs) == 1 {
		if got, perr := sealbox.ParsePublicKey(string(resp.Kvs[0].Value)); perr == nil && got == pub {
			return nil
		}
	}
	return w.Put(ctx, key, pub.String())
}
