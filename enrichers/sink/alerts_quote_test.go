package sink

import (
	"os"
	"strings"
	"testing"
)

// The SanzuSinkPartitionBlocked annotations tell the operator which Connect log lines to read: they must
// quote the messages the sink logs.
func TestAlertsQuoteTheLogLines(t *testing.T) {
	b, err := os.ReadFile("../../prometheus/rules/sanzu-alerts.yaml")
	if err != nil {
		t.Fatal(err)
	}
	rules := string(b)
	// msgWaiting: the visibility and the window_edge clause, each at both levels; msgHoldPast: visibility
	for m, want := range map[string]int{msgWaiting: 4, msgHoldPast: 2} {
		if n := strings.Count(rules, `\"`+m+`\"`); n != want {
			t.Errorf("sanzu-alerts.yaml quotes %q %d times, want %d (warning and critical SanzuSinkPartitionBlocked)", m, n, want)
		}
	}
}
