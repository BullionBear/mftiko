package state

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
)

// twoRegions is the topology the routing tests share: a TW STS that uses MD and TD in both regions.
func twoRegions() Topology {
	return Topology{
		Regions: map[string]Region{
			"tw": {Endpoints: []string{"http://127.0.0.1:1"}},
			"jp": {Endpoints: []string{"http://127.0.0.1:2"}},
		},
		Instances: map[string]string{
			"sts-tw-1": "tw", "md-tw-1": "tw", "td-tw-1": "tw", ControllerInstance: "tw",
			"md-jp-1": "jp", "td-jp-1": "jp",
		},
	}
}

func TestKeys(t *testing.T) {
	const r = Root
	cases := []struct {
		got, want string
		plane     Plane
		inst      string
		region    string // in twoRegions
	}{
		{SessionSpecKey("sts-tw-1", "a1b2c3"), r + "/sts/sts-tw-1/spec/a1b2c3", PlaneSTS, "sts-tw-1", "tw"},
		{SessionStatusKey("sts-tw-1", "a1b2c3"), r + "/sts/sts-tw-1/status/a1b2c3", PlaneSTS, "sts-tw-1", "tw"},
		{AccountKey(PlaneTD, "td-jp-1", 42), r + "/td/td-jp-1/account/42", PlaneTD, "td-jp-1", "jp"},
		{PubkeyKey(PlaneTD, "td-jp-1"), r + "/td/td-jp-1/pubkey", PlaneTD, "td-jp-1", "jp"},
		{AccountKey(PlaneMD, "md-tw-1", 42), r + "/md/md-tw-1/account/42", PlaneMD, "md-tw-1", "tw"},
		{PubkeyKey(PlaneMD, "md-tw-1"), r + "/md/md-tw-1/pubkey", PlaneMD, "md-tw-1", "tw"},
		{ScopeKey("td-jp-1", 42, 7), r + "/td/td-jp-1/scope/42/7", PlaneTD, "td-jp-1", "jp"},
		{ScopePrefix("td-tw-1"), r + "/td/td-tw-1/scope/", PlaneTD, "td-tw-1", "tw"},
		{SessionDemandKey("sts-tw-1", "a1b2c3"), r + "/sts/sts-tw-1/demand/a1b2c3", PlaneSTS, "sts-tw-1", "tw"},
		// A TW session asking for JP market data: the controller writes the demand into JP's cluster; JP's MD
		// acks there (E00-D005 rule 1).
		{
			MDDemandKey("md-jp-1", "a1b2c3", "feed/trade.BinanceUM_Perp_BTCUSDT"),
			r + "/md/md-jp-1/demand/a1b2c3/feed/trade.BinanceUM_Perp_BTCUSDT", PlaneMD, "md-jp-1", "jp",
		},
		{
			MDDemandKey("md-tw-1", "a1b2c3", "select/top10"),
			r + "/md/md-tw-1/demand/a1b2c3/select/top10", PlaneMD, "md-tw-1", "tw",
		},
		{
			TDDemandKey("td-jp-1", "a1b2c3", 42),
			r + "/td/td-jp-1/demand/a1b2c3/42", PlaneTD, "td-jp-1", "jp",
		},
		{
			MDAckKey("md-jp-1", "a1b2c3", "feed/trade.BinanceUM_Perp_BTCUSDT"),
			r + "/md/md-jp-1/ack/a1b2c3/feed/trade.BinanceUM_Perp_BTCUSDT", PlaneMD, "md-jp-1", "jp",
		},
		{
			TDAckKey("td-jp-1", "a1b2c3", 42),
			r + "/td/td-jp-1/ack/a1b2c3/42", PlaneTD, "td-jp-1", "jp",
		},
		// The controller's own keys, in its home region (E09-D007).
		{ElectionPrefix(PlaneCtl, ControllerInstance), r + "/ctl/controller/election", PlaneCtl, ControllerInstance, "tw"},
		{EpochKey(PlaneCtl, ControllerInstance), r + "/ctl/controller/epoch", PlaneCtl, ControllerInstance, "tw"},
		{WriterKey(PlaneCtl, ControllerInstance), r + "/ctl/controller/writer", PlaneCtl, ControllerInstance, "tw"},
		{AgentKey(PlaneCtl, ControllerInstance), r + "/ctl/controller/agent", PlaneCtl, ControllerInstance, "tw"},
		{ElectionPrefix(PlaneMD, "md-jp-1"), r + "/md/md-jp-1/election", PlaneMD, "md-jp-1", "jp"},
		{EpochKey(PlaneSTS, "sts-tw-1"), r + "/sts/sts-tw-1/epoch", PlaneSTS, "sts-tw-1", "tw"},
		{WriterKey(PlaneTD, "td-tw-1"), r + "/td/td-tw-1/writer", PlaneTD, "td-tw-1", "tw"},
		{AgentKey(PlaneMD, "md-tw-1"), r + "/md/md-tw-1/agent", PlaneMD, "md-tw-1", "tw"},
		{WorkerStatusKey(PlaneTD, "td-jp-1", "0123456789abcdef"), r + "/td/td-jp-1/worker/0123456789abcdef", PlaneTD, "td-jp-1", "jp"},
		{IncarnationKey(PlaneSTS, "sts-tw-1", "0123456789abcdef"), r + "/sts/sts-tw-1/incarnation/0123456789abcdef", PlaneSTS, "sts-tw-1", "tw"},
		{SelectorKey("md-jp-1", "s1"), r + "/md/md-jp-1/selector/s1", PlaneMD, "md-jp-1", "jp"},
		{PlacementKey("md-tw-1", "a1"), r + "/md/md-tw-1/placement/a1", PlaneMD, "md-tw-1", "tw"},

		{SessionSpecPrefix("sts-tw-1"), r + "/sts/sts-tw-1/spec/", PlaneSTS, "sts-tw-1", "tw"},
		{SessionStatusPrefix("sts-tw-1"), r + "/sts/sts-tw-1/status/", PlaneSTS, "sts-tw-1", "tw"},
		{AccountPrefix(PlaneTD, "td-tw-1"), r + "/td/td-tw-1/account/", PlaneTD, "td-tw-1", "tw"},
		{DemandPrefix(PlaneSTS, "sts-tw-1"), r + "/sts/sts-tw-1/demand/", PlaneSTS, "sts-tw-1", "tw"},
		{DemandPrefix(PlaneMD, "md-jp-1"), r + "/md/md-jp-1/demand/", PlaneMD, "md-jp-1", "jp"},
		{DemandPrefix(PlaneTD, "td-jp-1"), r + "/td/td-jp-1/demand/", PlaneTD, "td-jp-1", "jp"},
		{MDAckPrefix("md-jp-1"), r + "/md/md-jp-1/ack/", PlaneMD, "md-jp-1", "jp"},
		{TDAckPrefix("td-tw-1"), r + "/td/td-tw-1/ack/", PlaneTD, "td-tw-1", "tw"},
		{IncarnationPrefix(PlaneMD, "md-jp-1"), r + "/md/md-jp-1/incarnation/", PlaneMD, "md-jp-1", "jp"},
		{SelectorPrefix("md-jp-1"), r + "/md/md-jp-1/selector/", PlaneMD, "md-jp-1", "jp"},
		{PlacementPrefix("md-tw-1"), r + "/md/md-tw-1/placement/", PlaneMD, "md-tw-1", "tw"},
		{WorkerStatusPrefix(PlaneSTS, "sts-tw-1"), r + "/sts/sts-tw-1/worker/", PlaneSTS, "sts-tw-1", "tw"},
	}
	topo := twoRegions()
	for _, c := range cases {
		if c.got != c.want {
			t.Errorf("key %q, want %q", c.got, c.want)
			continue
		}
		p, inst, err := Owner(c.got)
		if err != nil || p != c.plane || inst != c.inst {
			t.Errorf("Owner(%q) = %s, %s, %v; want %s, %s", c.got, p, inst, err, c.plane, c.inst)
		}
		region, err := topo.RegionOfKey(c.got)
		if err != nil || region != c.region {
			t.Errorf("RegionOfKey(%q) = %s, %v; want %s", c.got, region, err, c.region)
		}
	}
}

func TestOwnerRejects(t *testing.T) {
	for _, key := range []string{
		"",
		"/other/v1/md/md-tw-1/agent",
		"/mftiko/v10/md/md-tw-1/agent", // Root is a path prefix, not a string prefix
		"mftiko/v1/md/md-tw-1/agent",
		Root,
		Root + "/",
		Root + "/md",
		Root + "/md/md-tw-1", // too few segments: no key class
		Root + "/xx/md-tw-1/agent",
		Root + "//md-tw-1/agent",
		Root + "/md//agent",
		Root + "/md/MD-TW-1/agent",
		Root + "/md/1md/agent",
		Root + "/md/" + strings.Repeat("a", 65) + "/agent",
	} {
		if p, inst, err := Owner(key); !errors.Is(err, ErrBadKey) {
			t.Errorf("Owner(%q) = %s, %s, %v; want ErrBadKey", key, p, inst, err)
		}
	}
	if _, inst, err := Owner(Root + "/md/" + strings.Repeat("a", 64) + "/agent"); err != nil || len(inst) != 64 {
		t.Errorf("64-character instance name: %q, %v", inst, err)
	}
}

func TestWorkerHash(t *testing.T) {
	sum := sha256.Sum256([]byte("td/42"))
	want := hex.EncodeToString(sum[:])[:16]
	if got := WorkerHash("td/42"); got != want || len(got) != 16 {
		t.Fatalf("WorkerHash(td/42) = %q, want %q", got, want)
	}
	if WorkerHash("td/42") == WorkerHash("td/43") {
		t.Fatal("different worker keys, same hash")
	}
}

func TestSessionOf(t *testing.T) {
	const id = "a1b2c3"
	for _, key := range []string{
		SessionSpecKey("sts-tw-1", id),
		SessionStatusKey("sts-tw-1", id),
		SessionDemandKey("sts-tw-1", id),
		MDDemandKey("md-jp-1", id, "feed/trade.Binance_Spot_BTCUSDT"),
		MDDemandKey("md-jp-1", id, "select/top"),
		MDAckKey("md-jp-1", id, "feed/trade.Binance_Spot_BTCUSDT"),
		TDDemandKey("td-tw-1", id, 42),
		TDAckKey("td-tw-1", id, 42),
	} {
		if got, ok := SessionOf(key); !ok || got != id {
			t.Errorf("SessionOf(%q) = %q, %v", key, got, ok)
		}
	}
	for _, key := range []string{
		SessionSpecPrefix("sts-tw-1"),
		SessionSpecKey("sts-tw-1", id) + "/x",
		AccountKey(PlaneTD, "td-tw-1", 42),
		ScopeKey("td-tw-1", 42, 7),
		DemandPrefix(PlaneMD, "md-jp-1") + id,
		DemandPrefix(PlaneMD, "md-jp-1") + id + "/",
		MDAckPrefix("md-jp-1"),
		AgentKey(PlaneSTS, "sts-tw-1"),
		WorkerStatusKey(PlaneTD, "td-tw-1", "0123456789abcdef"),
		IncarnationKey(PlaneMD, "md-jp-1", "0123456789abcdef"),
		SelectorKey("md-jp-1", "abc"),
		PlacementKey("md-jp-1", "abc"),
		DemandPrefix(PlaneCtl, ControllerInstance) + id + "/x",
		"/elsewhere/sts/sts-tw-1/spec/" + id,
	} {
		if got, ok := SessionOf(key); ok {
			t.Errorf("SessionOf(%q) = %q, want none", key, got)
		}
	}
}

func TestParseSince(t *testing.T) {
	if got, ok := FormatSince(0); ok || got != "" {
		t.Fatalf("zero: %q %v", got, ok)
	}
	if got, ok := FormatSince(-3); ok || got != "" {
		t.Fatalf("negative: %q %v", got, ok)
	}
	got, ok := FormatSince(10)
	if !ok || got != "10" {
		t.Fatalf("format: %q %v", got, ok)
	}
	for _, s := range []string{"10", "9", "100"} {
		n, ok := ParseSince([]byte(s))
		back, backOK := FormatSince(n)
		if !ok || !backOK || back != s {
			t.Fatalf("parse %s -> %d %q ok %v", s, n, back, ok)
		}
	}
	for _, s := range []string{"", "0", "01", "+1", "-1", "1\n", " 1", "1.0", "x"} {
		if n, ok := ParseSince([]byte(s)); ok {
			t.Fatalf("accepted %q as %d", s, n)
		}
	}
}
