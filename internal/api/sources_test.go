package api

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"google.golang.org/protobuf/proto"

	apiv1 "github.com/BullionBear/mftiko/contract/gen/api/v1"
	sessionv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1"
	"github.com/BullionBear/mftiko/internal/platform/artifact"
	"github.com/BullionBear/mftiko/internal/platform/artifact/artifacttest"
)

func ptr[T any](v T) *T { return &v }

func reasons(fields fieldList) string {
	var out []string
	for _, f := range fields {
		out = append(out, f.Path+" "+f.Reason)
	}
	return strings.Join(out, "; ")
}

func TestStructuralSources(t *testing.T) {
	s := &Server{cfg: Config{Allow: []string{"registry.example/desk"}}}
	src := func(name string) apiv1.SourceSelector {
		return apiv1.SourceSelector{Name: name, Repository: "registry.example/desk/sbe", Ref: "v1"}
	}
	feed := func(name, source string) apiv1.FeedDeclInput {
		f := apiv1.FeedDeclInput{Feed: name, MdInstance: "md-tw-1"}
		if source != "" {
			f.Source = &source
		}
		return f
	}
	many := make([]apiv1.SourceSelector, 17)
	for i := range many {
		many[i] = src("s" + string(rune('a'+i)))
	}
	for name, tc := range map[string]struct {
		sources []apiv1.SourceSelector
		feeds   []apiv1.FeedDeclInput
		want    string
	}{
		"none":         {nil, []apiv1.FeedDeclInput{feed("a", "")}, ""},
		"used":         {[]apiv1.SourceSelector{src("sbe")}, []apiv1.FeedDeclInput{feed("a", "sbe"), feed("b", "")}, ""},
		"unused":       {[]apiv1.SourceSelector{src("sbe")}, []apiv1.FeedDeclInput{feed("a", "")}, "/sources/0/name no feed uses it"},
		"unknown":      {nil, []apiv1.FeedDeclInput{feed("a", "sbe")}, "/feeds/0/source is not in sources"},
		"empty source": {nil, []apiv1.FeedDeclInput{{Feed: "a", Source: ptr("")}}, "/feeds/0/source is not in sources"},
		"duplicate":    {[]apiv1.SourceSelector{src("sbe"), src("sbe")}, []apiv1.FeedDeclInput{feed("a", "sbe")}, "/sources/1/name duplicate"},
		"bad name":     {[]apiv1.SourceSelector{src("SBE")}, nil, "/sources/0/name is not a valid name"},
		"not allowed": {[]apiv1.SourceSelector{{Name: "x", Repository: "registry.example/other/x", Ref: "v1"}},
			[]apiv1.FeedDeclInput{feed("a", "x")}, "/sources/0/repository is not allowed"},
		"no ref": {[]apiv1.SourceSelector{{Name: "x", Repository: "registry.example/desk/x"}},
			[]apiv1.FeedDeclInput{feed("a", "x")}, "/sources/0/ref required"},
		"params": {[]apiv1.SourceSelector{{Name: "x", Repository: "registry.example/desk/x", Ref: "v1", Params: ptr(json.RawMessage(`[1]`))}},
			[]apiv1.FeedDeclInput{feed("a", "x")}, "/sources/0/params must be a JSON object"},
		"too many": {many, nil, "/sources must have at most 16 items"},
	} {
		var fields fieldList
		req := apiv1.SessionCreate{Feeds: &tc.feeds}
		if tc.sources != nil {
			req.Sources = &tc.sources
		}
		s.structuralSources(req, &fields)
		if got := reasons(fields); got != tc.want && !(name == "too many" && strings.HasPrefix(got, tc.want)) {
			t.Errorf("%s: %q, want %q", name, got, tc.want)
		}
	}
}

// A source takes its API key in params (E24-D033). A file that names an account instead is refused, not ignored.
func TestSourceNamesNoAccount(t *testing.T) {
	_, fields := decodeCreate([]byte(`{"sources":[{"name":"x","repository":"r/x","ref":"v1","api_id":7}]}`))
	if got := reasons(fields); got != "/api_id is not accepted" {
		t.Fatalf("%q", got)
	}
}

func TestFillSources(t *testing.T) {
	reg := artifacttest.New(t)
	repo := reg.Addr() + "/desk/sbe"
	digest := reg.Push(t, "desk/sbe", "v1", artifact.KindMDConn, tinyELF(), nil)
	reg.Push(t, "desk/td", "v1", artifact.KindTDAccount, tinyELF(), nil)
	cat, err := artifact.OpenCatalog(artifact.Registry{PlainHTTPHosts: []string{reg.Addr()}})
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{log: zerolog.Nop(), cfg: Config{Allow: []string{reg.Addr() + "/desk"}}, catalog: cat}
	fill := func(sources ...apiv1.SourceSelector) (*sessionv1.SessionSpec, string) {
		t.Helper()
		var fields fieldList
		spec := &sessionv1.SessionSpec{}
		if err := s.fillSources(context.Background(), apiv1.SessionCreate{Sources: &sources}, spec, &fields); err != nil {
			t.Fatal(err)
		}
		return spec, reasons(fields)
	}
	params := json.RawMessage("{ \"streams\": [\"trade\"],\n \"b\": 1 }")
	spec, bad := fill(
		apiv1.SourceSelector{Name: "tag", Repository: repo + "/", Ref: "v1", Params: &params},
		apiv1.SourceSelector{Name: "digest", Repository: repo, Ref: digest, Params: ptr(json.RawMessage(`{"streams":["trade"],"b":1}`))},
		apiv1.SourceSelector{Name: "other", Repository: repo, Ref: digest},
	)
	if bad != "" || len(spec.Sources) != 3 {
		t.Fatalf("%q %v", bad, spec.Sources)
	}
	a, b, c := spec.Sources[0], spec.Sources[1], spec.Sources[2]
	if a.Code != digest || a.Repository != repo || string(a.Params) != `{"streams":["trade"],"b":1}` || len(a.Id) != 16 {
		t.Fatalf("%v", a)
	}
	if a.Id != b.Id || a.Id == c.Id {
		t.Fatalf("ids %s %s %s: the same digest and params are one source", a.Id, b.Id, c.Id)
	}
	rotated := proto.CloneOf(a)
	rotated.Params = []byte(`{"streams":["trade"],"b":2}`)
	if sourceID(rotated) == a.Id {
		t.Fatal("other params, such as a new API key, are another source")
	}

	for ref, want := range map[string]apiv1.SourceSelector{
		"/sources/0/ref was not found":              {Name: "x", Repository: repo, Ref: "nope"},
		"/sources/0/ref is not an md.conn artifact": {Name: "x", Repository: reg.Addr() + "/desk/td", Ref: "v1"},
	} {
		if _, bad := fill(want); bad != ref {
			t.Errorf("%q, want %q", bad, ref)
		}
	}

	// What the spec holds is what the view shows.
	view := s.specView(&sessionv1.SessionSpec{Sources: []*sessionv1.SourceDecl{a}, Feeds: []*sessionv1.FeedDecl{{Feed: "trade.X", MdInstance: "m", Source: "tag"}}})
	if len(view.Sources) != 1 || view.Sources[0].Id != a.Id || view.Sources[0].Digest != digest || string(*view.Sources[0].Params) != string(a.Params) || *view.Feeds[0].Source != "tag" {
		t.Fatalf("%+v", view)
	}
}
