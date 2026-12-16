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
	// msgWaiting: the visibility clause and the clause shared by generation, unit_missing, unit_history and identity, each
	// at both levels (warning and critical); msgHoldPast: the visibility clause at both levels
	for m, want := range map[string]int{msgWaiting: 4, msgHoldPast: 2} {
		if n := strings.Count(rules, `\"`+m+`\"`); n != want {
			t.Errorf("sanzu-alerts.yaml quotes %q %d times, want %d (warning and critical SanzuSinkPartitionBlocked)", m, n, want)
		}
	}
}
