package sinkout

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The sink's OnFatal must leave a stable, greppable ERROR line and the termination message, then exit 3.
func TestFatalExitLogsAndWritesTerminationLog(t *testing.T) {
	dir := t.TempDir()
	tl := filepath.Join(dir, "termination-log")
	if err := os.WriteFile(tl, nil, 0o666); err != nil { // Kubernetes creates the file; the writer does not
		t.Fatal(err)
	}
	oldExit, oldPath := exitProcess, terminationLogPath
	defer func() { exitProcess, terminationLogPath = oldExit, oldPath }()
	terminationLogPath = tl
	code := -1
	exitProcess = func(c int) { code = c }
	var logged []string
	fatalExit(func(f string, a ...any) { logged = append(logged, fmt.Sprintf(f, a...)) }, "partition 3 waits 5m0s for block seq 9")
	if code != 3 {
		t.Fatalf("exit code %d, want 3", code)
	}
	if len(logged) != 1 || !strings.HasPrefix(logged[0], `sanzu_exit: reason="predecessor_watchdog: partition 3 waits`) || !strings.Contains(logged[0], "code=3") {
		t.Fatalf("log lines %q", logged)
	}
	b, _ := os.ReadFile(tl)
	if want := ExitLine("predecessor_watchdog: partition 3 waits 5m0s for block seq 9", 3) + "\n"; string(b) != want {
		t.Fatalf("termination log %q, want %q", b, want)
	}
}

// Docker has no /dev/termination-log: nothing is created and nothing fails.
func TestTerminationLogMissingIsHarmless(t *testing.T) {
	p := filepath.Join(t.TempDir(), "absent")
	if err := WriteTerminationLog(p, "x"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(p); !os.IsNotExist(err) {
		t.Fatal("the writer created the file")
	}
}
