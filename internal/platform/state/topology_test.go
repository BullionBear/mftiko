package state

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestValidate(t *testing.T) {
	if err := someInstances().Validate(); err != nil {
		t.Fatalf("good topology: %v", err)
	}
	ep := []string{"http://127.0.0.1:1"}
	if err := (Topology{Instances: map[string]string{"md-tw-1": "tw"}}).Validate(); !errors.Is(err, ErrBadTopology) {
		t.Errorf("no endpoints: %v", err)
	}
	if err := (Topology{Endpoints: []string{""}}).Validate(); !errors.Is(err, ErrBadTopology) {
		t.Errorf("empty endpoint: %v", err)
	}
	if err := (Topology{Endpoints: ep, Instances: map[string]string{"md-tw-1": ""}}).Validate(); !errors.Is(err, ErrBadTopology) {
		t.Errorf("no region: %v", err)
	}
	for _, name := range []string{"", "MD-tw-1", "1md", "md/tw", "td.a", "td*a", "td>a", "td a", strings.Repeat("a", 65)} {
		if err := (Topology{Endpoints: ep, Instances: map[string]string{name: "tw"}}).Validate(); !errors.Is(err, ErrBadTopology) {
			t.Errorf("instance %q: Validate = %v, want ErrBadTopology", name, err)
		}
	}
}

func TestRegions(t *testing.T) {
	topo := someInstances()
	if got := topo.Regions(); !slices.Equal(got, []string{"jp", "tw"}) {
		t.Fatalf("Regions = %v", got)
	}
	if r, err := topo.RegionOf("md-jp-1"); err != nil || r != "jp" {
		t.Fatalf("RegionOf(md-jp-1) = %s, %v", r, err)
	}
	if _, err := topo.RegionOf("md-kr-1"); !errors.Is(err, ErrUnknownInstance) {
		t.Fatalf("unknown instance: %v", err)
	}
	// The region comes from the map, never from the name.
	topo.Instances["md-jp-2"] = "tw"
	if r, _ := topo.RegionOf("md-jp-2"); r != "tw" {
		t.Fatalf("md-jp-2 is labelled tw, got %s", r)
	}
}
