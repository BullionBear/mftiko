package agent

import (
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"

	mdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/mdctl/v1"
	sessionv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1"
	shimv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/shim/v1"
	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/internal/platform/agent"
	"github.com/BullionBear/mftiko/internal/platform/agent/declared"
)

// A declared source is an MD worker a session spec names by digest (E24-D002). The agent does not read its
// params, nor the venue and topic of its feeds (E24-D003): one worker per source_id on this instance, and that
// worker's Report says which feeds it serves.

// sourceConnPrefix starts the worker key of a declared source, md/src/<source_id>. A built-in key has two more
// parts, so parseConn never reads one as the other.
const sourceConnPrefix = "md/src/"

// Ack reasons the agent gives a declared source by itself.
const (
	// ReasonSourcesOff is an instance that cannot run declared sources: it has no signing key or no registry.
	ReasonSourcesOff = "sources_not_enabled"
	reasonSourceBad  = "bad source"
)

var (
	sourceIDPat   = regexp.MustCompile(`^[0-9a-f]{16}$`)
	sourceCodePat = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
)

// Sources is where the declared implementations come from (E24-D009).
type Sources interface {
	// Want is every declaration in use, at each commit. What it names is fetched and kept; the rest may go.
	Want(decls []*sessionv1.SourceDecl)
	// Ready says whether decl can be started now. reason is why it cannot; permanent is a reason that no retry
	// changes, such as an artifact of the wrong kind.
	Ready(decl *sessionv1.SourceDecl) (ok bool, reason string, permanent bool)
	// Launch is the process of decl, with env added to the artifact's.
	Launch(decl *sessionv1.SourceDecl, env []string) (*shimv1.Launch, error)
}

// declaredSources is a declared.Store as Sources.
type declaredSources struct{ *declared.Store }

// DeclaredSources runs what sessions declare from their registries (E24-D009). Its artifacts are kind md.conn.
func DeclaredSources(st *declared.Store) Sources { return declaredSources{st} }

func sourceRef(d *sessionv1.SourceDecl) declared.Ref {
	return declared.Ref{Repository: d.GetRepository(), Digest: d.GetCode()}
}

func (s declaredSources) Want(decls []*sessionv1.SourceDecl) {
	refs := make([]declared.Ref, len(decls))
	for i, d := range decls {
		refs[i] = sourceRef(d)
	}
	s.Store.Want(refs)
}

func (s declaredSources) Ready(d *sessionv1.SourceDecl) (bool, string, bool) {
	return s.Store.Ready(sourceRef(d))
}

func (s declaredSources) Launch(d *sessionv1.SourceDecl, env []string) (*shimv1.Launch, error) {
	return s.Store.Launch(sourceRef(d), env)
}

// SourceCreds is a new NATS user for one spawn of a declared worker, allowed only that source's subjects on this
// instance (E24-D005).
type SourceCreds func(sourceID string) (*mdctlv1.NatsCredentials, error)

func sourceOK(d *sessionv1.SourceDecl) bool {
	return sourceIDPat.MatchString(d.GetId()) && sourceCodePat.MatchString(d.GetCode()) && d.GetRepository() != ""
}

func sourceKey(id string) string { return sourceConnPrefix + id }

func isSourceKey(k string) bool { return strings.HasPrefix(k, sourceConnPrefix) }

// feedToken reports whether s can be one NATS subject token (E08-D019).
func feedToken(s string) bool {
	return s != "" && !strings.ContainsAny(s, ".*>") && !strings.ContainsFunc(s, unicode.IsSpace)
}

// placeID keeps one feed of two implementations apart in the placement. A built-in feed is its own id, so what
// etcd holds from before sources still matches.
func placeID(src *sessionv1.SourceDecl, feed string) string {
	if src == nil {
		return feed
	}
	return src.GetId() + "|" + feed
}

// subjectRoot is the instance part of a subject: {inst}, and {inst}.{source_id} for a declared source (E24-D004).
func subjectRoot(inst string, src *sessionv1.SourceDecl) string {
	if src == nil {
		return inst
	}
	return inst + "." + src.GetId()
}

// sourceHash is the spawn identity of a declared worker. The id already covers the digest, params and api_id; acct
// is there when api_id is set, because its credentials can change under the same id.
func sourceHash(src *sessionv1.SourceDecl, acct *Account) string {
	in := "src\n" + src.GetId()
	if acct != nil {
		in += "\n" + hashAccount(acct)
	}
	sum := sha256.Sum256([]byte(in))
	return hex.EncodeToString(sum[:8])
}

// assignSources places the feeds of declared sources, and keeps the ones lingering. It has no budget and no URL:
// how many connections a source opens, and where to, is the worker's business.
func (out *derived) assignSources(inst string, feeds []feedIn) {
	for _, f := range feeds {
		src := f.Entry.Source
		if src == nil || f.Reject != "" {
			continue
		}
		id, conn := placeID(src, f.Entry.Feed), sourceKey(src.GetId())
		if _, ok := out.Atoms[id]; !ok {
			out.Atoms[id] = placed{Source: src, Conn: conn, Feeds: []string{f.Entry.Feed}}
		}
		out.Outcomes[f.Key] = outcome{
			Subject: feedSubject(inst, src, f.Entry.Feed), Worker: agent.WorkerKey(conn), Feed: f.Entry.Feed, Source: src,
		}
	}
}

// policy is the plane's: every worker is restarted. A silent built-in worker is only reported; a silent declared
// one is stopped, or its acks would stay READY with nothing published (E24-D008).
type policy struct{ agent.Always }

func (p policy) Silent(k agent.WorkerKey, d time.Duration) bool {
	return isSourceKey(string(k)) || p.Always.Silent(k, d)
}

// holdSources drops the plan of a declared worker that cannot start yet and is not running. A worker that is
// already observed stays planned whatever its artifact is now: it has what it needs (P9).
func (p *plane) holdSources(plans map[agent.WorkerKey]agent.Plan[Spec, Live], observed map[agent.WorkerKey]agent.Observed) {
	var decls []*sessionv1.SourceDecl
	for _, pl := range plans {
		if pl.Spawn.Source != nil {
			decls = append(decls, pl.Spawn.Source)
		}
	}
	slices.SortFunc(decls, func(a, b *sessionv1.SourceDecl) int { return strings.Compare(a.GetId(), b.GetId()) })
	if p.sources == nil {
		for k := range plans {
			if _, seen := observed[k]; isSourceKey(string(k)) && !seen {
				delete(plans, k)
			}
		}
		return
	}
	p.sources.Want(decls)
	for _, d := range decls {
		k := agent.WorkerKey(sourceKey(d.GetId()))
		if _, seen := observed[k]; seen {
			continue
		}
		if ok, _, _ := p.sources.Ready(d); !ok {
			delete(plans, k)
		}
	}
}

// sourceWaiting is the ack of a declared source that has never been spawned: why it cannot be.
func (p *plane) sourceWaiting(o outcome, st statev1.EntryState, reason string) (statev1.EntryState, string) {
	if p.sources == nil {
		return statev1.EntryState_ENTRY_STATE_REJECTED, ReasonSourcesOff
	}
	ok, why, permanent := p.sources.Ready(o.Source)
	switch {
	case ok || why == "":
		return st, reason
	case permanent:
		return statev1.EntryState_ENTRY_STATE_REJECTED, why
	default:
		return st, why
	}
}
