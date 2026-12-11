package main

import (
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime/debug"
	"sync/atomic"
	"syscall"
	"time"

	sink "github.com/metajar/sanzu/enrichers/build/connect/sink"
)

// logExit writes one logfmt line (the format of connect/pipeline*.yaml's logger) to w and the
// termination log. level is "error" for every exit nobody asked for.
func logExit(w io.Writer, level, reason string, code int) {
	line := sink.ExitLine(reason, code)
	fmt.Fprintf(w, "time=%q level=%s msg=%q\n", time.Now().UTC().Format(time.RFC3339), level, line)
	_ = sink.WriteTerminationLog(sink.TerminationLogPath, line)
}

// runMain runs the engine and returns the process exit code. Every way out that is not a plain
// signal-requested stop leaves one `sanzu_exit:` ERROR line (the sink's watchdog exit is logged in
// the sink), so a restart always has a reason in the log:
//   - the engine returned an error or a non-zero code (config error, a component that cannot start, a
//     forced stop after shutdown_timeout);
//   - the engine returned 0 after a stream ran, without a stop signal: the pipeline ended by itself (an input closed). Its
//     own log line is only INFO ("Pipeline has terminated"), and Docker's restart: unless-stopped and
//     Kubernetes restart the container just the same;
//   - a panic on the main goroutine (exit 2; the stack goes to w). A panic on another goroutine is
//     printed by the Go runtime itself ("panic: ...", exit 2).
func runMain(w io.Writer, run func(onStream func()) (int, error)) (code int) {
	var streamed atomic.Bool
	var signalled atomic.Value
	sigs := make(chan os.Signal, 2)
	signal.Notify(sigs, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(sigs)
	go func() {
		for s := range sigs {
			signalled.CompareAndSwap(nil, s.String())
		}
	}()
	defer func() {
		if r := recover(); r != nil {
			logExit(w, "error", fmt.Sprintf("panic: %v", r), 2)
			fmt.Fprintf(w, "%s\n", debug.Stack())
			code = 2
		}
	}()
	c, err := run(func() { streamed.Store(true) })
	switch {
	case err != nil:
		if c == 0 {
			c = 1
		}
		fmt.Fprintln(w, err.Error()) // what RunCLI printed
		logExit(w, "error", "engine error: "+err.Error(), c)
	case c != 0:
		logExit(w, "error", "engine exited", c)
	case signalled.Load() != nil:
		logExit(w, "info", "stopped by "+signalled.Load().(string), 0)
	case !streamed.Load():
		// a one-shot subcommand (blobl, lint, test, ...): a normal end, nothing restarts it
	default:
		logExit(w, "error", "engine returned without a stop signal: the pipeline ended by itself (an input closed)", 0)
	}
	return c
}
