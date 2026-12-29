package main

import (
	"math"
	"os"
	"path/filepath"
	"runtime/debug"
	"testing"
)

func TestLimitMemory(t *testing.T) {
	before := debug.SetMemoryLimit(-1)
	paths := cgroupLimits
	t.Cleanup(func() {
		debug.SetMemoryLimit(before)
		cgroupLimits = paths
	})
	for _, tc := range []struct {
		name, file, env string
		want            int64
	}{
		{"limited", "536870912\n", "", 536870912 / 10 * 9},
		{"unlimited", "max\n", "", math.MaxInt64},
		{"no such file", "", "", math.MaxInt64},
		{"already set by the user", "536870912\n", "1GiB", math.MaxInt64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			debug.SetMemoryLimit(math.MaxInt64)
			t.Setenv("GOMEMLIMIT", tc.env)
			path := filepath.Join(t.TempDir(), "memory.max")
			if tc.file != "" {
				if err := os.WriteFile(path, []byte(tc.file), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			cgroupLimits = []string{path}
			limitMemory()
			if got := debug.SetMemoryLimit(-1); got != tc.want {
				t.Errorf("got %d, want %d", got, tc.want)
			}
		})
	}
}
