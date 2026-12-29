package main

import (
	"os"
	"runtime/debug"
	"strconv"
	"strings"
)

// cgroupLimits are where Linux shows a container its memory limit, in cgroup
// version 2 and version 1.
var cgroupLimits = []string{
	"/sys/fs/cgroup/memory.max",
	"/sys/fs/cgroup/memory/memory.limit_in_bytes",
}

// limitMemory makes the garbage collector work harder when the process gets
// close to the container's memory limit, instead of being killed at it. Without
// a limit it changes nothing, and GOMEMLIMIT takes precedence.
func limitMemory() {
	if os.Getenv("GOMEMLIMIT") != "" {
		return
	}
	for _, path := range cgroupLimits {
		if limit, ok := readLimit(path); ok {
			debug.SetMemoryLimit(limit / 10 * 9) // the rest is for memory that Go does not manage
			return
		}
	}
}

// readLimit reads a number of bytes. The file holds "max" if there is no limit.
func readLimit(path string) (int64, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	return n, err == nil && n > 0
}
