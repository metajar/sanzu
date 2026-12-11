package main

import (
	"bytes"
	"errors"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestRunMainExitReasons(t *testing.T) {
	cases := []struct {
		name     string
		run      func(onStream func()) (int, error)
		wantCode int
		wantLine string
		level    string
	}{
		{"error", func(onStream func()) (int, error) { return 1, errors.New("bad config") }, 1, `reason="engine error: bad config" code=1`, "error"},
		{"nonzero", func(onStream func()) (int, error) { return 3, nil }, 3, `reason="engine exited" code=3`, "error"},
		{"ended by itself", func(onStream func()) (int, error) { onStream(); return 0, nil }, 0, `reason="engine returned without a stop signal`, "error"},
		{"panic", func(onStream func()) (int, error) { panic("boom") }, 2, `reason="panic: boom" code=2`, "error"},
		{"sigterm", func(onStream func()) (int, error) {
			onStream()
			syscall.Kill(os.Getpid(), syscall.SIGTERM)
			time.Sleep(200 * time.Millisecond)
			return 0, nil
		}, 0, `reason="stopped by terminated" code=0`, "info"},
	}
	for _, c := range cases {
		var buf bytes.Buffer
		if got := runMain(&buf, c.run); got != c.wantCode {
			t.Errorf("%s: code %d, want %d", c.name, got, c.wantCode)
		}
		out := buf.String()
		// the msg is logfmt-quoted, so the reason's quotes are escaped
		if !strings.Contains(out, "level="+c.level+" ") || !strings.Contains(out, strings.ReplaceAll("sanzu_exit: "+c.wantLine, `"`, `\"`)) {
			t.Errorf("%s: log %q lacks level=%s and %q", c.name, out, c.level, c.wantLine)
		}
	}
}

// `redpanda-connect blobl`, `lint`, `test`: exit 0 without a stream is not a restart reason; nothing is logged.
func TestRunMainOneShotSubcommandIsSilent(t *testing.T) {
	var buf bytes.Buffer
	if got := runMain(&buf, func(func()) (int, error) { return 0, nil }); got != 0 || buf.Len() != 0 {
		t.Fatalf("code %d, output %q", got, buf.String())
	}
}
