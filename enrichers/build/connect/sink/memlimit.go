package sinkout

import (
	"os"
	"runtime/debug"
	"strconv"
	"strings"
)

// The Go runtime lets the heap grow to twice its live size before collecting, so a process whose
// live data is 250 MiB is OOM-killed in a 512 MiB container. Unless GOMEMLIMIT is set, the limit
// is taken from the container's cgroup (80% of it): the collector then works harder as the heap
// nears the limit instead of the kernel killing the process.
func init() {
	if os.Getenv("GOMEMLIMIT") != "" {
		return
	}
	for _, p := range []string{"/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"} {
		if b, err := os.ReadFile(p); err == nil {
			if lim, ok := softLimit(string(b)); ok {
				debug.SetMemoryLimit(lim)
			}
			return
		}
	}
}

// softLimit is 80% of a cgroup memory limit; ok is false for "max" or an implausibly large (unset) value.
func softLimit(s string) (int64, bool) {
	n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil || n <= 0 || n >= 1<<50 {
		return 0, false
	}
	return n / 10 * 8, true
}
