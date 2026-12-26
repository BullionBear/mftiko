package state

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// Root is the prefix of every key (PROTOCOL §3.1). An incompatible change moves to /mftiko/v2/.
const Root = "/mftiko/v1"

// Plane is the first path segment after Root: which kind of agent an instance is (DECISIONS E00-D001), or the
// controller (E09-D007).
type Plane string

const (
	PlaneSTS Plane = "sts"
	PlaneMD  Plane = "md"
	PlaneTD  Plane = "td"
	// PlaneCtl is the controller. It campaigns and fences like an agent but has no workers.
	PlaneCtl Plane = "ctl"
)

// ControllerInstance is the controller's instance name. Every controller process uses it, so two of them fence
// each other in every cluster even when their topologies disagree on the home region (PROTOCOL §3.2 W2, E09-D007).
// Topology.Instances[ControllerInstance] is the home region.
const ControllerInstance = "controller"

func (p Plane) valid() bool { return p.agent() || p == PlaneCtl }

// agent reports whether p is one of the three agent planes, the ones with workers.
func (p Plane) agent() bool { return p == PlaneSTS || p == PlaneMD || p == PlaneTD }

// instanceName is the instance name syntax (PROTOCOL §2).
var instanceName = regexp.MustCompile(`^[a-z][a-z0-9-]{0,63}$`)

// WorkerHash is h in PROTOCOL §2: hex(sha256(worker key))[:16].
func WorkerHash(workerKey string) string {
	sum := sha256.Sum256([]byte(workerKey))
	return hex.EncodeToString(sum[:8])
}

func instPrefix(p Plane, inst string) string { return Root + "/" + string(p) + "/" + inst + "/" }

func apiIDString(id int64) string { return strconv.FormatInt(id, 10) }

// SessionSpecKey is the session spec, written by the API server, watched by the controller and the STS agent
// (PROTOCOL §3.1).
func SessionSpecKey(stsInst, sessionID string) string { return SessionSpecPrefix(stsInst) + sessionID }

// SessionSpecPrefix lists every session spec of an STS instance.
func SessionSpecPrefix(stsInst string) string { return instPrefix(PlaneSTS, stsInst) + "spec/" }

// SessionStatusKey is the session status, written by the STS agent, watched by the controller and the API server
// (PROTOCOL §3.1).
func SessionStatusKey(stsInst, sessionID string) string {
	return SessionStatusPrefix(stsInst) + sessionID
}

// SessionStatusPrefix lists every session status of an STS instance.
func SessionStatusPrefix(stsInst string) string { return instPrefix(PlaneSTS, stsInst) + "status/" }

// AccountKey is an account declaration, written by the API server, watched by the agent of the instance it is sealed
// to (PROTOCOL §3.1): the TD instance of an account, or the MD instance of a source that names one (E24-D006).
func AccountKey(p Plane, inst string, apiID int64) string {
	return AccountPrefix(p, inst) + apiIDString(apiID)
}

// AccountPrefix lists every account sealed to a TD or MD instance.
func AccountPrefix(p Plane, inst string) string { return instPrefix(p, inst) + "account/" }

// TDPrefix is every key under the TD plane. The API watches it for public keys (E21-D037).
const TDPrefix = Root + "/td/"

// PubkeyKey is one TD or MD instance's X25519 public key, standard base64, with no lease
// (E21-D004, E21-D035, E24-D006). Its agent writes it after the election. The API reads it.
func PubkeyKey(p Plane, inst string) string { return instPrefix(p, inst) + "pubkey" }

// ScopePrefix lists every scope of a TD instance (E21-D009).
func ScopePrefix(tdInst string) string { return instPrefix(PlaneTD, tdInst) + "scope/" }

// ScopeKey is the earliest submit time of one instrument on one account. The value is
// FormatSince of since_ns. The TD agent writes it with no lease and never deletes it (E21-D009, E21-D067).
// uid is the SYM instrument UID.
func ScopeKey(tdInst string, apiID int64, uid uint32) string {
	return ScopePrefix(tdInst) + apiIDString(apiID) + "/" + strconv.FormatUint(uint64(uid), 10)
}

// FormatSince is the scope value of a positive since_ns: decimal, no sign, no leading zero (E21-D009).
func FormatSince(ns int64) (string, bool) {
	if ns <= 0 {
		return "", false
	}
	return strconv.FormatInt(ns, 10), true
}

// ParseSince reads a scope value. Only FormatSince's decimal is accepted (E21-D067).
func ParseSince(b []byte) (int64, bool) {
	n, err := strconv.ParseInt(string(b), 10, 64)
	if err != nil {
		return 0, false
	}
	got, ok := FormatSince(n)
	if !ok || got != string(b) {
		return 0, false
	}
	return n, true
}

// DemandPrefix lists every demand the controller wrote for an agent instance (PROTOCOL §3.3): an STS instance's
// SessionDemands, an MD or TD instance's DemandEntries.
func DemandPrefix(p Plane, inst string) string { return instPrefix(p, inst) + "demand/" }

// SessionDemandKey is the controller's assignment of a session to an STS instance (PROTOCOL §3.1, §3.3).
func SessionDemandKey(stsInst, sessionID string) string {
	return DemandPrefix(PlaneSTS, stsInst) + sessionID
}

// MDDemandKey is an MD demand entry, written by the controller into the MD instance's cluster (PROTOCOL §3.1, E00-D005).
// entry is feed/{feed key} or select/{name}, appended verbatim.
func MDDemandKey(mdInst, sessionID, entry string) string {
	return DemandPrefix(PlaneMD, mdInst) + sessionID + "/" + entry
}

// TDDemandKey is a TD demand entry, written by the controller into the TD instance's cluster (PROTOCOL §3.1, E00-D005).
func TDDemandKey(tdInst, sessionID string, apiID int64) string {
	return DemandPrefix(PlaneTD, tdInst) + sessionID + "/" + apiIDString(apiID)
}

// MDAckKey is the MD agent's EntryStatus for one demand entry (PROTOCOL §3.1, §3.5).
func MDAckKey(mdInst, sessionID, entry string) string {
	return MDAckPrefix(mdInst) + sessionID + "/" + entry
}

// MDAckPrefix lists every ack of an MD instance.
func MDAckPrefix(mdInst string) string { return instPrefix(PlaneMD, mdInst) + "ack/" }

// TDAckKey is the TD agent's EntryStatus for one demand entry (PROTOCOL §3.1, §3.5).
func TDAckKey(tdInst, sessionID string, apiID int64) string {
	return TDAckPrefix(tdInst) + sessionID + "/" + apiIDString(apiID)
}

// TDAckPrefix lists every ack of a TD instance.
func TDAckPrefix(tdInst string) string { return instPrefix(PlaneTD, tdInst) + "ack/" }

// ElectionPrefix is where an instance's agents, or the controller's processes, campaign (PROTOCOL §3.2 W2).
// concurrency.Election appends the "/".
func ElectionPrefix(p Plane, inst string) string { return instPrefix(p, inst) + "election" }

// EpochKey holds the instance's epoch, 20-digit zero-padded decimal (PROTOCOL §2, §3.2 W2).
func EpochKey(p Plane, inst string) string { return instPrefix(p, inst) + "epoch" }

// WriterKey is the fencing key, one copy in every cluster the instance writes to (PROTOCOL §3.2 W2).
func WriterKey(p Plane, inst string) string { return instPrefix(p, inst) + "writer" }

// AgentKey is the AgentRecord of an agent or of the controller (PROTOCOL §3.1).
func AgentKey(p Plane, inst string) string { return instPrefix(p, inst) + "agent" }

// RetiredPrefix lists every permanent retirement marker. It is not under
// /{plane}/{inst}/, so cleaning that prefix does not remove it (E12-D033).
const RetiredPrefix = Root + "/retired/"

// RetiredKey is the permanent marker that inst is retired. The value is the
// instance name; readers care only that the key exists. It lives in inst's
// home region. The API writes it and does not delete it (E12-D033, E12-D036).
func RetiredKey(inst string) string { return RetiredPrefix + inst }

// RetiredInstance reports the instance named by an exact retirement key.
// A prefix, a range, or a key with a further path segment is not one.
func RetiredInstance(key string) (string, bool) {
	inst, ok := strings.CutPrefix(key, RetiredPrefix)
	if !ok || !instanceName.MatchString(inst) {
		return "", false
	}
	return inst, true
}

// RetireCleanTargets are the keys mftiko-retire-clean may delete for one
// instance (E12-D035). prefixes take a prefix delete; exact are single keys.
// They are the keys W1 assigns to that instance. spec, demand and account are
// absent: a grant wide enough to delete them would let a live agent delete
// another writer's keys. scope is absent too: it is this TD agent's key, and it
// is kept forever (E21-D067).
func RetireCleanTargets(p Plane, inst string) (prefixes, exact []string) {
	if !p.agent() {
		return nil, nil
	}
	exact = []string{EpochKey(p, inst), WriterKey(p, inst), AgentKey(p, inst)}
	prefixes = []string{
		ElectionPrefix(p, inst) + "/",
		WorkerStatusPrefix(p, inst),
		IncarnationPrefix(p, inst),
	}
	switch p {
	case PlaneSTS:
		prefixes = append(prefixes, SessionStatusPrefix(inst))
	case PlaneMD:
		prefixes = append(prefixes, MDAckPrefix(inst), SelectorPrefix(inst), PlacementPrefix(inst))
	case PlaneTD:
		prefixes = append(prefixes, TDAckPrefix(inst))
	}
	return prefixes, exact
}

// WorkerStatusKey is one worker's WorkerStatus; h is WorkerHash of the worker key (PROTOCOL §3.1).
func WorkerStatusKey(p Plane, inst, h string) string { return WorkerStatusPrefix(p, inst) + h }

// WorkerStatusPrefix lists every WorkerStatus of an instance.
func WorkerStatusPrefix(p Plane, inst string) string { return instPrefix(p, inst) + "worker/" }

// IncarnationKey is the last incarnation taken for a worker key; h is WorkerHash of it (PROTOCOL §3.2 W6).
func IncarnationKey(p Plane, inst, h string) string { return IncarnationPrefix(p, inst) + h }

// IncarnationPrefix lists every incarnation counter of an instance.
func IncarnationPrefix(p Plane, inst string) string { return instPrefix(p, inst) + "incarnation/" }

// SelectorKey is an MD selector's state, shared by selectors with the same spec (PROTOCOL §3.4).
func SelectorKey(mdInst, specHash string) string { return SelectorPrefix(mdInst) + specHash }

// SelectorPrefix lists every selector state of an MD instance, read back on restart (PROTOCOL §3.4).
func SelectorPrefix(mdInst string) string { return instPrefix(PlaneMD, mdInst) + "selector/" }

// PlacementKey is where an MD atom is placed (PROTOCOL §3.4).
func PlacementKey(mdInst, atomHash string) string { return PlacementPrefix(mdInst) + atomHash }

// PlacementPrefix lists every placement of an MD instance, read back on restart (PROTOCOL §3.4).
func PlacementPrefix(mdInst string) string { return instPrefix(PlaneMD, mdInst) + "placement/" }

// SessionOf is the session_id a key is scoped to: a session spec, status or demand of an STS instance, or a demand
// entry or ack of an MD or TD instance. Every other key has none. A key of an absent session still names it: the API
// treats such an id as taken (E10-D042).
func SessionOf(key string) (string, bool) {
	p, _, err := Owner(key)
	if err != nil {
		return "", false
	}
	seg := strings.SplitN(strings.TrimPrefix(key, Root+"/"), "/", 5) // plane, inst, kind, session_id, entry
	if len(seg) < 4 || seg[3] == "" {
		return "", false
	}
	switch kind := seg[2]; p {
	case PlaneSTS:
		if len(seg) == 4 && (kind == "spec" || kind == "status" || kind == "demand") {
			return seg[3], true
		}
	case PlaneMD, PlaneTD:
		if len(seg) == 5 && seg[4] != "" && (kind == "demand" || kind == "ack") {
			return seg[3], true
		}
	}
	return "", false
}

// Owner returns the plane and instance a key belongs to: the two path segments after Root. Every key in
// PROTOCOL §3.1 is /{plane}/{inst}/..., and that instance is the one the routing rule (PROTOCOL §3, E00-D005) names:
// session spec, demand and status -> the STS instance, demand entry and ack -> the provider, everything else -> the
// instance.
// A prefix that ends right after the instance (Root/{plane}/{inst}/) also resolves.
func Owner(key string) (Plane, string, error) {
	rest, ok := strings.CutPrefix(key, Root+"/")
	if !ok {
		return "", "", fmt.Errorf("%w: %q is not under %s", ErrBadKey, key, Root)
	}
	seg := strings.SplitN(rest, "/", 3)
	if len(seg) < 3 {
		return "", "", fmt.Errorf("%w: %q has no /{plane}/{inst}/", ErrBadKey, key)
	}
	p, inst := Plane(seg[0]), seg[1]
	if !p.valid() {
		return "", "", fmt.Errorf("%w: %q has unknown plane %q", ErrBadKey, key, seg[0])
	}
	if !instanceName.MatchString(inst) {
		return "", "", fmt.Errorf("%w: %q has bad instance name %q", ErrBadKey, key, inst)
	}
	return p, inst, nil
}
