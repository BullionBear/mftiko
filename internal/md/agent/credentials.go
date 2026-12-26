package agent

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	mdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/mdctl/v1"
	sessionv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1"
	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/internal/platform/agent"
	"github.com/BullionBear/mftiko/internal/platform/sealbox"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// A declared source may name an account (SourceDecl.api_id, E24-D006). The API seals that account's credentials to
// this instance and projects them to /md/{inst}/account/{api_id}, as it does for a TD instance. The agent opens them
// when it spawns the worker, and passes them in Init. They are nowhere else in the clear.

// Reasons an ack gives while a source's credentials are not there. sealbox.Reason has the ones about opening them.
const (
	ReasonNoAccount = "account_not_found"
	// ReasonCredentialsOff is an instance without a seal key. The API refuses such a session, because the instance
	// has published no public key; this is for a spec that did not come through it.
	ReasonCredentialsOff = "credentials_not_enabled"
)

var errBadAccount = errors.New("bad account")

// Account is what the API projected for one api_id. Sealed is a sealbox for this instance's key.
type Account struct {
	APIID  int64
	Kind   string
	Sealed []byte
}

// Unsealer opens an account's credentials with this instance's key. Its error says why without quoting them.
type Unsealer func(sealed []byte, apiID int64, kind string) (sealbox.Credentials, error)

// accountKey reads /mftiko/v1/md/{inst}/account/{api_id}.
func accountKey(key string) (string, bool) {
	plane, inst, err := state.Owner(key)
	if err != nil {
		return "", false
	}
	return strings.CutPrefix(key, state.AccountPrefix(plane, inst))
}

func decodeAccount(id string, value []byte) (Entry, error) {
	n, err := strconv.ParseInt(id, 10, 64)
	if err != nil || n <= 0 {
		return Entry{}, errBadAccount
	}
	a := &statev1.Account{}
	if err := proto.Unmarshal(value, a); err != nil {
		return Entry{}, errBadAccount
	}
	return Entry{Account: &Account{APIID: n, Kind: a.GetKind(), Sealed: append([]byte(nil), a.GetSealedCredentials()...)}}, nil
}

// accountsOf are the accounts among the watched keys.
func accountsOf(d agent.Demand[Entry]) map[int64]*Account {
	out := map[int64]*Account{}
	for _, e := range d.Items {
		if e.Account != nil {
			out[e.Account.APIID] = e.Account
		}
	}
	return out
}

// needsAccount is the reason src cannot run with a, or "".
func (p *plane) needsAccount(src *sessionv1.SourceDecl, a *Account) string {
	switch {
	case src.GetApiId() == 0:
		return ""
	case p.unseal == nil:
		return ReasonCredentialsOff
	case a == nil:
		return ReasonNoAccount
	}
	_, err := p.unseal(a.Sealed, a.APIID, a.Kind)
	return sealbox.Reason(err)
}

// attachAccounts puts the sealed credentials in the spec of each source that names an account, so a worker is
// replaced when they change. A source whose credentials are missing or do not open has no worker, a running one
// included: the API keeps them for as long as a session names them, so they are gone on purpose.
func (p *plane) attachAccounts(plans map[agent.WorkerKey]agent.Plan[Spec, Live], accounts map[int64]*Account) {
	p.noCreds = map[string]string{}
	for k, pl := range plans {
		src := pl.Spawn.Source
		if src == nil || src.GetApiId() == 0 {
			continue
		}
		a := accounts[src.GetApiId()]
		if why := p.needsAccount(src, a); why != "" {
			p.noCreds[src.GetId()] = why
			delete(plans, k)
			continue
		}
		pl.Spawn.Account = a
		plans[k] = pl
	}
}

// credentials opens the account of spec for one Init, or returns nil when its source names none.
func (p *Program) credentials(spec Spec) (*mdctlv1.Credentials, error) {
	if spec.Source.GetApiId() == 0 {
		return nil, nil
	}
	if spec.Account == nil || p.Unseal == nil {
		return nil, errors.New("md: source " + spec.Source.GetId() + " has no credentials")
	}
	c, err := p.Unseal(spec.Account.Sealed, spec.Account.APIID, spec.Account.Kind)
	if err != nil {
		return nil, errors.New("md: credentials: " + sealbox.Reason(err))
	}
	return &mdctlv1.Credentials{KeyType: c.KeyType, Key: c.Key, Secret: c.Secret, Passphrase: c.Passphrase}, nil
}

// hashAccount covers what a respawn is needed for. The digest is over the sealed bytes, never the credentials.
func hashAccount(a *Account) string {
	sum := sha256.Sum256(a.Sealed)
	return strconv.FormatInt(a.APIID, 10) + "\n" + a.Kind + "\n" + hex.EncodeToString(sum[:])
}
