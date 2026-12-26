package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	apiv1 "github.com/BullionBear/mftiko/contract/gen/api/v1"
	sessionv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1"
	"github.com/BullionBear/mftiko/internal/platform/artifact"
)

// maxSources is SessionCreate.sources.maxItems.
const maxSources = 16

// sourceID is SourceDecl.id (E24-D003): two declarations with the same id share a worker on an MD instance, so it
// covers everything the worker is started with. params is last: it is the only part that can hold a newline.
func sourceID(d *sessionv1.SourceDecl) string {
	h := sha256.New()
	fmt.Fprintf(h, "%s\n%s\n%s\n", d.GetRepository(), d.GetCode(), strconv.FormatInt(d.GetApiId(), 10))
	h.Write(d.GetParams())
	return hex.EncodeToString(h.Sum(nil)[:8])
}

// structuralSources checks sources without the registry, and that each feed's source is one of them.
func (s *Server) structuralSources(req apiv1.SessionCreate, fields *fieldList) {
	names := map[string]bool{} // name -> a feed uses it
	if req.Sources != nil {
		if len(*req.Sources) > maxSources {
			fields.add("/sources", "must have at most 16 items")
		}
		for i, src := range *req.Sources {
			p := fmt.Sprintf("/sources/%d", i)
			if !inputNamePat.MatchString(src.Name) {
				fields.add(p+"/name", "is not a valid name")
			} else if _, dup := names[src.Name]; dup {
				fields.add(p+"/name", "duplicate")
			} else {
				names[src.Name] = false
			}
			if _, bad, _ := s.admitRepository(p+"/repository", src.Repository); len(bad) > 0 {
				*fields = append(*fields, bad...)
			}
			if src.Ref == "" {
				fields.add(p+"/ref", "required")
			}
			if src.Params != nil {
				if _, err := compactObject(*src.Params); err != nil {
					fields.add(p+"/params", "must be a JSON object")
				}
			}
			if src.ApiId != nil && (*src.ApiId < 1 || *src.ApiId > maxAPIID) {
				fields.add(p+"/api_id", "must be between 1 and 9007199254740991")
			}
		}
	}
	if req.Feeds != nil {
		for i, f := range *req.Feeds {
			if f.Source == nil {
				continue
			}
			if _, ok := names[*f.Source]; !ok {
				fields.add(fmt.Sprintf("/feeds/%d/source", i), "is not in sources")
				continue
			}
			names[*f.Source] = true
		}
	}
	if req.Sources != nil {
		for i, src := range *req.Sources {
			if used, ok := names[src.Name]; ok && !used {
				fields.add(fmt.Sprintf("/sources/%d/name", i), "no feed uses it")
			}
		}
	}
}

// fillSources resolves each source to a digest and reads its manifest, as fillStrategy does for the strategy
// (E10-D119, E10-D120). The contracts are the ones the MD agent will ask for: a worker without them would only be
// refused later, on the host.
func (s *Server) fillSources(ctx context.Context, req apiv1.SessionCreate, spec *sessionv1.SessionSpec, fields *fieldList) error {
	if req.Sources == nil || len(*req.Sources) == 0 {
		return nil
	}
	if s.catalog == nil {
		return errRegistryUnconfigured
	}
	need, _ := artifact.WorkerContracts(artifact.KindMDConn)
	for i, src := range *req.Sources {
		p := fmt.Sprintf("/sources/%d", i)
		repo := strings.TrimRight(src.Repository, "/")
		dig, err := s.versionDigest(ctx, repo, src.Ref)
		if err == nil {
			var info artifact.ManifestInfo
			if info, err = s.catalog.ReadManifest(ctx, repo, dig); err == nil {
				switch {
				case info.Manifest.Kind != artifact.KindMDConn:
					fields.add(p+"/ref", "is not an md.conn artifact")
					continue
				case !containsAll(info.Manifest.Contracts, need):
					fields.add(p+"/ref", "does not list the contracts "+strings.Join(need, ", "))
					continue
				}
				dig = info.Digest
			}
		}
		if ferrs, ferr := registryFields(err, p+"/ref", "was not found"); ferr != nil {
			return ferr
		} else if len(ferrs) > 0 {
			*fields = append(*fields, ferrs...)
			continue
		}
		decl := &sessionv1.SourceDecl{Name: src.Name, Code: dig, Repository: repo}
		if src.Params != nil {
			b, err := compactObject(*src.Params)
			if err != nil {
				fields.add(p+"/params", "must be a JSON object")
				continue
			}
			decl.Params = b
		}
		if src.ApiId != nil {
			decl.ApiId = *src.ApiId
			if err := s.sourceAccount(ctx, req, decl, p+"/api_id", fields); err != nil {
				return err
			}
		}
		decl.Id = sourceID(decl)
		spec.Sources = append(spec.Sources, decl)
	}
	return nil
}

// sourceAccount checks the account a source names, and that every MD instance that will run the source can be sent its
// credentials: one that has published no public key has no seal key, and its agent would never start the worker.
func (s *Server) sourceAccount(ctx context.Context, req apiv1.SessionCreate, decl *sessionv1.SourceDecl, path string, fields *fieldList) error {
	row, err := s.getAccount(ctx, decl.GetApiId())
	if errors.Is(err, errNotFound) || (err == nil && row.Deleted != nil) {
		fields.add(path, "was not found")
		return nil
	}
	if err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, f := range *req.Feeds { // structuralSources: a feed uses every source
		if f.Source == nil || *f.Source != decl.GetName() || seen[f.MdInstance] {
			continue
		}
		seen[f.MdInstance] = true
		var none *pubkeyUnavailable
		if _, err := s.pubkeyFor(ctx, f.MdInstance); errors.As(err, &none) {
			fields.add(path, "md instance "+f.MdInstance+" does not take credentials: it has no public key")
		} else if err != nil {
			return err
		}
	}
	return nil
}

func containsAll(have, need []string) bool {
	for _, n := range need {
		if !slices.Contains(have, n) {
			return false
		}
	}
	return true
}
