package cli

import (
	"strings"
	"testing"

	apiv1 "github.com/BullionBear/mftiko/contract/gen/api/v1"
)

// session show names the implementation of each feed; a session without sources prints what it did before.
func TestSessionTextSources(t *testing.T) {
	name := "sbe"
	d := apiv1.SessionDetail{Spec: apiv1.SessionSpecView{
		Feeds: []apiv1.FeedDeclInput{{Feed: "trade.X", Source: &name}, {Feed: "kline_1m.X"}, {Feed: "bestquote.X", Source: &name}},
	}}
	text, err := sessionText(d, nil)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(text, "SOURCES") {
		t.Fatalf("a session without sources:\n%s", text)
	}
	d.Spec.Sources = []apiv1.SourceDecl{{Name: name, Id: "0123456789abcdef", Repository: "r/sbe", Digest: "sha256:" + strings.Repeat("ab", 32)}}
	if text, err = sessionText(d, nil); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"SOURCES", "0123456789abcdef", "r/sbe", "trade.X,bestquote.X"} {
		if !strings.Contains(text, want) {
			t.Errorf("no %q in\n%s", want, text)
		}
	}
}
