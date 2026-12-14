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
	for _, m := range []string{msgWaiting, msgHoldPast} {
		if n := strings.Count(rules, `\"`+m+`\"`); n != 2 {
			t.Errorf("sanzu-alerts.yaml quotes %q %d times, want 2 (warning and critical SanzuSinkPartitionBlocked)", m, n)
		}
	}
}
