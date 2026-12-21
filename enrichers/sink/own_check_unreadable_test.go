package sink

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// The server logs cannot be read for more than 10 minutes (a slow system.query_log: code 159): nothing is settled
// meanwhile, the INSERTs go on, and then every token is counted as not checked, once, and never as wrong.
func TestOwnCheckWhenTheLogsCannotBeRead(t *testing.T) {
	e := newOwnEnv(t)
	e.err = errors.New("Code: 159. Timeout exceeded")
	e.write(t, 1, 0, 20)
	for i := range 10 { // one more INSERT per minute, while the reads fail
		e.after(time.Minute)
		e.write(t, uint64(i+2), int64(21+10*i), int64(30+10*i))
		e.want(t, "reads fail", 0, 0, i+2)
	}
	if n := e.f.rawCount("ch-1-1")[identity{0, 120, t0}]; n != 1 {
		t.Fatalf("raw holds the last row %d times: the INSERTs must not wait for the check", n)
	}
	for range 12 { // every token passes the limit
		e.after(time.Minute)
	}
	e.want(t, "reads failed for longer than the limit", 0, 11, 0)
	for range 5 {
		e.after(time.Minute)
	}
	e.want(t, "later", 0, 11, 0)
	named := map[string]int{}
	for _, l := range e.lc.lines() {
		if strings.Contains(l, "the server logs do not say whether") {
			for i := range 11 {
				if strings.Contains(l, ceToken(i)) {
					named[ceToken(i)]++
				}
			}
		}
	}
	for i := range 11 {
		if named[ceToken(i)] != 1 {
			t.Errorf("token %d named in %d lines, want 1", i, named[ceToken(i)])
		}
	}
}
