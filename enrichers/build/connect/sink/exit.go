package sinkout

import (
	"fmt"
	"os"
)

// Every exit that Sanzu code causes is announced with one ERROR log line that starts with ExitPrefix and
// is written to the termination log, so that "why did Connect restart" has an answer in `kubectl describe
// pod` (Last State / Message), `docker logs` (grep sanzu_exit) and the process exit code:
//
//	sanzu_exit: reason="<what>" code=<n>
//
// Codes: 3 = the sink's predecessor watchdog (a bug: a block never reached the sink), 2 = a Go panic
// (main), 1 = the engine returned an error or stopped on its own (main), 0 with a log line = the engine
// returned without a stop signal (the pipeline ended by itself: Docker's `restart: unless-stopped` and
// Kubernetes still restart it). SIGKILL (OOM kill, `docker kill`, kubectl delete --grace-period=0) leaves
// no line: the container's exit code is 137 and Docker's State.OOMKilled / Kubernetes' Reason: OOMKilled
// say whether it was memory.
const ExitPrefix = "sanzu_exit"

// TerminationLogPath is where Kubernetes reads a container's termination message from.
const TerminationLogPath = "/dev/termination-log"

// ExitLine is the log line (without time and level) for an exit.
func ExitLine(reason string, code int) string {
	return fmt.Sprintf("%s: reason=%q code=%d", ExitPrefix, reason, code)
}

// WriteTerminationLog writes line to path when that file exists and can be written (Kubernetes
// creates /dev/termination-log; Docker has none, and this never creates it). Best effort.
func WriteTerminationLog(path, line string) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if _, err := f.WriteString(line + "\n"); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// fatalExit is the sink's OnFatal: log the exit line at ERROR, write the termination log, exit 3.
func fatalExit(logf func(format string, args ...any), reason string) {
	line := ExitLine("predecessor_watchdog: "+reason, 3)
	logf("%s: exiting so that the process is restarted", line)
	if err := WriteTerminationLog(terminationLogPath, line); err != nil {
		logf("sanzu_exit: could not write the termination log: %v", err)
	}
	exitProcess(3)
}
