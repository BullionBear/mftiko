package agent

import (
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// decoder reads the keys of one instance.
type decoder struct{ inst string }

// Decode reads one key: a demand, the value a state.v1.DemandEntry whose api_id is the key's; or an
// account, the value a state.v1.Account.
func (d decoder) Decode(key string, value []byte) (Entry, error) {
	if rest, ok := strings.CutPrefix(key, state.DemandPrefix(state.PlaneTD, d.inst)); ok {
		session, id, ok := splitDemand(rest)
		if !ok {
			return Entry{}, errBadKey
		}
		e := &statev1.DemandEntry{}
		if err := proto.Unmarshal(value, e); err != nil {
			return Entry{}, errBadDemand
		}
		x, isAccount := e.GetTarget().(*statev1.DemandEntry_ApiId)
		switch {
		case !isAccount:
			return Entry{}, errNotAccount
		case x.ApiId != id:
			return Entry{}, errMismatch
		}
		return Entry{Demand: &Demand{Session: session, APIID: id}}, nil
	}
	if rest, ok := strings.CutPrefix(key, state.AccountPrefix(state.PlaneTD, d.inst)); ok {
		id, err := strconv.ParseInt(rest, 10, 64)
		if err != nil || id <= 0 {
			return Entry{}, errBadKey
		}
		a := &statev1.Account{}
		if err := proto.Unmarshal(value, a); err != nil {
			return Entry{}, errBadAccount
		}
		acct := &Account{
			APIID: id, Kind: a.GetKind(), Sealed: append([]byte(nil), a.GetSealedCredentials()...),
			Enabled: a.GetEnabled(), CancelOnDisconnectS: a.GetSettings().GetCancelOnDisconnectS(),
		}
		if w := a.GetWorker(); w != nil {
			acct.Worker = &Worker{Repository: w.GetRepository(), Code: w.GetCode(), Params: append([]byte(nil), w.GetParams()...)}
		}
		return Entry{Account: acct}, nil
	}
	return Entry{}, errBadKey
}
