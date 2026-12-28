package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	apiv1 "github.com/BullionBear/mftiko/contract/gen/api/v1"
	"github.com/BullionBear/mftiko/internal/platform/artifact"
)

// The spelling of an account kind and of an exchange the platform does not know (E24-D024): as the registry's are,
// BinanceUM and binance.
var (
	kindNameRe     = regexp.MustCompile(`^[A-Z][A-Za-z0-9]{0,63}$`)
	exchangeNameRe = regexp.MustCompile(`^[a-z][a-z0-9]{0,63}$`)
)

// accountKind is the kind of a new account, and whether the registry has it. One that it has not needs an exchange, and
// its credentials have no rules. One that the built-in worker does not run (E06-D014) needs a declared worker.
func (s *Server) accountKind(name string, exchange *string, declared bool) (Kind, bool, []apiv1.FieldError) {
	if k, ok := s.kindByName(name); ok {
		switch {
		case k.Exchange == "" || !k.Supported() && !declared: // E21-D008, E21-D031
			return Kind{}, false, []apiv1.FieldError{{Path: "/kind", Reason: "is not accepted"}}
		case exchange != nil:
			return k, true, []apiv1.FieldError{{Path: "/exchange", Reason: "is only for a kind the platform does not know"}}
		}
		return k, true, nil
	}
	switch {
	case !kindNameRe.MatchString(name) || exchange == nil:
		// Most likely a misspelled built-in kind.
		return Kind{}, false, []apiv1.FieldError{{Path: "/kind", Reason: "is not accepted: a kind the platform does not know needs exchange"}}
	case !exchangeNameRe.MatchString(*exchange):
		return Kind{}, false, []apiv1.FieldError{{Path: "/exchange", Reason: "is not a lower case name"}}
	}
	return Kind{Name: name, Exchange: *exchange}, false, nil
}

// workerChange reads AccountUpdate.worker as JSON merge patch does: a missing member leaves the worker as it is, and
// null takes the declared one off (E24-D023). The generated type cannot tell the two apart.
func workerChange(body []byte, w *apiv1.AccountWorkerSelector) (bool, *apiv1.AccountWorkerSelector) {
	var raw map[string]json.RawMessage
	if json.Unmarshal(body, &raw) != nil {
		return false, nil
	}
	v, ok := raw["worker"]
	if ok && bytes.Equal(bytes.TrimSpace(v), []byte("null")) {
		return true, nil
	}
	return ok, w
}

// checkWorker is what can be said about a declared worker without the registry.
func (s *Server) checkWorker(w *apiv1.AccountWorkerSelector) []apiv1.FieldError {
	if w == nil {
		return nil
	}
	_, fields, _ := s.admitRepository("/worker/repository", w.Repository)
	if w.Ref == "" {
		fields.add("/worker/ref", "required")
	}
	if w.Params != nil {
		if _, err := compactObject(*w.Params); err != nil {
			fields.add("/worker/params", "must be a JSON object")
		}
	}
	return fields
}

// resolveWorker reads the manifest of a declared worker, as fillSources does for an MD source. Nil stays nil.
func (s *Server) resolveWorker(ctx context.Context, w *apiv1.AccountWorkerSelector) (*accountWorker, []apiv1.FieldError, error) {
	if w == nil {
		return nil, nil, nil
	}
	repo := strings.TrimRight(w.Repository, "/")
	dig, fields, err := s.workerDigest(ctx, repo, w.Ref, artifact.KindTDAccount, "/worker/ref")
	if err != nil || len(fields) > 0 {
		return nil, fields, err
	}
	out := &accountWorker{Repository: repo, Code: dig}
	if w.Params != nil {
		b, err := compactObject(*w.Params)
		if err != nil {
			return nil, []apiv1.FieldError{{Path: "/worker/params", Reason: "must be a JSON object"}}, nil
		}
		out.Params = string(b)
	}
	return out, nil, nil
}

// workerDigest resolves ref to the digest of a worker artifact of kind, with the contracts the agent will ask for: one
// without them would only be refused later, on the host. path is where a complaint goes.
func (s *Server) workerDigest(ctx context.Context, repo, ref, kind, path string) (string, fieldList, error) {
	if s.catalog == nil {
		return "", nil, errRegistryUnconfigured
	}
	var info artifact.ManifestInfo
	dig, err := s.versionDigest(ctx, repo, ref)
	if err == nil {
		info, err = s.catalog.ReadManifest(ctx, repo, dig)
	}
	if fields, ferr := registryFields(err, path, "was not found"); ferr != nil || len(fields) > 0 {
		return "", fields, ferr
	}
	need, _ := artifact.WorkerContracts(kind)
	switch {
	case info.Manifest.Kind != kind:
		return "", fieldList{{Path: path, Reason: fmt.Sprintf("is not %s %s artifact", article(kind), kind)}}, nil
	case !containsAll(info.Manifest.Contracts, need):
		return "", fieldList{{Path: path, Reason: "does not list the contracts " + strings.Join(need, ", ")}}, nil
	}
	return info.Digest, nil, nil
}

func article(kind string) string {
	if kind == artifact.KindMDConn {
		return "an"
	}
	return "a"
}
