package controller

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"

	sessionv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1"
	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
)

// View is one reading of the store: every key as of one revision (E13-D020, E25-D002). Undecodable lists keys whose
// values did not decode; logic does not write or delete those keys (E13-D021).
//
// Nothing is derived from a view that is not Fresh: a store that has not finished its first list, or has not been heard
// from for too long, is left as it is (E13-D006, E13-D018).
//
// Assemble fills every map, so a view it built has no nil maps.
type View struct {
	Rev      int64
	Synced   bool               // the first list has finished
	Stale    bool               // not synced, or not heard from within the threshold
	Sessions map[string]Session // SessionRef(sts instance, session id)
	Demands  map[string]Demand  // key of an MD or TD demand entry
	Acks     map[string]Ack     // by key; only acks whose demand decoded
	Workers  map[string]Worker  // key of an STS session worker
	Agents   map[string]Agent   // instance name
	// Retired is the set of instance names whose /retired/{inst} key is present (E12-D034). Nil and empty mean no
	// instance is retired: derivation and lifecycle then behave as they do without the key.
	Retired     map[string]struct{}
	Undecodable []string // sorted
}

// Fresh reports whether the view may be acted on.
func (v View) Fresh() bool { return v.Synced && !v.Stale }

// Session is what one STS instance shows for one session id.
type Session struct {
	ID       string
	Instance string
	Spec     *sessionv1.SessionSpec
	SpecRev  int64 // mod revision of the spec key; 0 when Spec is nil. Generation is this (W3).
	Demand   *statev1.SessionDemand
	Status   *statev1.SessionStatus
	Worker   *Worker // the session worker, when its WorkerStatus is present
}

// Demand is one MD or TD demand entry.
type Demand struct {
	Key      string
	Instance string
	Plane    string // md or td
	Session  string
	Entry    string // feed/{feed key}, select/{name}, or the api id
	Value    *statev1.DemandEntry
}

// Ack is a provider's EntryStatus for a demand that is in the view.
// LastKnown is set when that provider's AgentRecord is absent: the value is
// the last one it wrote (PROTOCOL §3.5, W7).
type Ack struct {
	Key       string
	Instance  string
	Plane     string
	Session   string
	Entry     string
	Value     *statev1.EntryStatus
	LastKnown bool
}

// Worker is one STS session worker's WorkerStatus. LastKnown is set when that
// STS instance's AgentRecord is absent (W7). Session is empty when the hash
// matches no session on the instance; the worker is still in the view.
type Worker struct {
	Key       string
	Instance  string
	Hash      string
	Session   string
	Status    *statev1.WorkerStatus
	LastKnown bool
}

// Agent is an instance's AgentRecord. The key is absent when the record is
// not here.
type Agent struct {
	Instance string
	Plane    string
	Record   *statev1.AgentRecord
}

// SessionRef is the Sessions key: the STS instance and the session id.
func SessionRef(instance, id string) string { return instance + "/" + id }

// Snapshot is one instance's keys after classification. The daemon fills it; Assemble does not decode.
type Snapshot struct {
	Plane    string
	Instance string

	Specs          []SpecIn
	Statuses       []StatusIn
	SessionDemands []SessionDemandIn
	Workers        []WorkerIn
	Demands        []DemandIn
	Acks           []AckIn
	Agent          *statev1.AgentRecord // nil when the key is absent or did not decode
	Undecodable    []string
}

// SpecIn is one decoded session spec.
type SpecIn struct {
	Session string
	Rev     int64
	Value   *sessionv1.SessionSpec
}

// StatusIn is one decoded session status.
type StatusIn struct {
	Session string
	Value   *statev1.SessionStatus
}

// SessionDemandIn is one decoded STS assignment.
type SessionDemandIn struct {
	Session string
	Value   *statev1.SessionDemand
}

// WorkerIn is one decoded STS WorkerStatus. Hash is the key's last segment.
type WorkerIn struct {
	Key   string
	Hash  string
	Value *statev1.WorkerStatus
}

// DemandIn is one decoded MD or TD demand entry.
type DemandIn struct {
	Key     string
	Session string
	Entry   string
	Value   *statev1.DemandEntry
}

// AckIn is one decoded ack. DemandKey is the demand entry it answers.
type AckIn struct {
	Key       string
	DemandKey string
	Session   string
	Entry     string
	Value     *statev1.EntryStatus
}

// Assemble builds the view of one revision from the snapshots of the instances. The caller sets Rev, Synced, Stale and
// Retired.
func Assemble(snaps []Snapshot) View {
	v := View{
		Sessions: map[string]Session{},
		Demands:  map[string]Demand{},
		Acks:     map[string]Ack{},
		Workers:  map[string]Worker{},
		Agents:   map[string]Agent{},
		Retired:  map[string]struct{}{},
	}

	byInst := map[string]map[string]*Session{} // instance -> session id -> session
	for _, s := range snaps {
		byID := byInst[s.Instance]
		if byID == nil {
			byID = map[string]*Session{}
			byInst[s.Instance] = byID
		}
		touch := func(id string) *Session {
			sess := byID[id]
			if sess == nil {
				sess = &Session{ID: id, Instance: s.Instance}
				byID[id] = sess
			}
			return sess
		}
		for _, spec := range s.Specs {
			sess := touch(spec.Session)
			sess.Spec, sess.SpecRev = spec.Value, spec.Rev
		}
		for _, st := range s.Statuses {
			touch(st.Session).Status = st.Value
		}
		for _, d := range s.SessionDemands {
			touch(d.Session).Demand = d.Value
		}
		if s.Agent != nil {
			v.Agents[s.Instance] = Agent{
				Instance: s.Instance, Plane: s.Plane, Record: s.Agent,
			}
		}
		for _, d := range s.Demands {
			v.Demands[d.Key] = Demand{
				Key: d.Key, Instance: s.Instance, Plane: s.Plane,
				Session: d.Session, Entry: d.Entry, Value: d.Value,
			}
		}
	}
	for _, byID := range byInst {
		for id, sess := range byID {
			v.Sessions[SessionRef(sess.Instance, id)] = *sess
		}
	}

	for _, s := range snaps {
		known := s.Agent != nil
		byHash := map[string]string{} // worker hash -> session id, on this instance
		for id := range byInst[s.Instance] {
			byHash[workerHash(id)] = id
		}
		for _, in := range s.Workers {
			w := Worker{
				Key: in.Key, Instance: s.Instance, Hash: in.Hash,
				Status: in.Value, LastKnown: !known,
			}
			if id, ok := byHash[in.Hash]; ok {
				w.Session = id
			}
			v.Workers[w.Key] = w
			if w.Session == "" {
				continue
			}
			ref := SessionRef(s.Instance, w.Session)
			sess := v.Sessions[ref]
			sess.Worker = workerPtr(w)
			v.Sessions[ref] = sess
		}
		for _, a := range s.Acks {
			if _, ok := v.Demands[a.DemandKey]; !ok {
				continue // an ack with no demand item stays out of the view
			}
			v.Acks[a.Key] = Ack{
				Key: a.Key, Instance: s.Instance, Plane: s.Plane,
				Session: a.Session, Entry: a.Entry, Value: a.Value, LastKnown: !known,
			}
		}
	}

	bad := map[string]struct{}{}
	for _, s := range snaps {
		for _, k := range s.Undecodable {
			bad[k] = struct{}{}
		}
	}
	v.Undecodable = make([]string, 0, len(bad))
	for k := range bad {
		v.Undecodable = append(v.Undecodable, k)
	}
	slices.Sort(v.Undecodable)
	return v
}

// workerPtr copies w onto the heap. The session holds that copy; the Workers
// map holds its own, and neither is mutated after Assemble returns.
func workerPtr(w Worker) *Worker { return &w }

// workerHash is h for the session worker, hex(sha256("sts/"+id))[:16]
// (PROTOCOL §2, E13-D009). It matches state.WorkerHash; controller does not
// import state (E13-D001).
func workerHash(sessionID string) string {
	sum := sha256.Sum256([]byte("sts/" + sessionID))
	return hex.EncodeToString(sum[:8])
}
