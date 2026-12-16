package sink

import (
	"context"
	"log/slog"
	"strings"
	"testing"
)

// proxyCH answers the first n INSERTs like a proxy in front of ClickHouse: HTTP 400, no exception code.
type proxyCH struct {
	*fakeCH
	n    int
	body string
}

func (p *proxyCH) Insert(ctx context.Context, req InsertRequest) error {
	if p.n > 0 {
		p.n--
		return NewCHError(400, 0, p.body)
	}
	return p.fakeCH.Insert(ctx, req)
}

// A 400 that does not come from ClickHouse says nothing about the rows: they are sent again, none goes to the
// DLQ, and the log shows the start of what answered.
func TestProxy400IsNoBadRow(t *testing.T) {
	g := newGenEnv(t)
	lc := &logCapture{}
	body := "<html><h1>400 Bad request</h1>" + strings.Repeat("x", 1900) + "END</html>"
	s := New(Config{Topic: "flows-raw", Now: g.clock.Now, Sleep: g.clock.Sleep, ReportInterval: -1, Log: slog.New(lc)}, &proxyCH{fakeCH: g.f, n: 3, body: body})
	t.Cleanup(s.Close)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	g.write(s, 1, span{0, 9}) // fails on any row returned for the DLQ
	g.rollupIs(0, 9, 1)
	seen := false
	for _, r := range lc.recs {
		if strings.Contains(r, "400 Bad request") {
			seen = true
			if strings.Contains(r, "END") {
				t.Errorf("the WARN holds the whole body (%d bytes)", len(r))
			}
		}
	}
	if !seen {
		t.Errorf("no log line shows what answered: %q", lc.recs)
	}
}
