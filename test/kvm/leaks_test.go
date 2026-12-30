//go:build linux

package kvm

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// vmmProcesses returns the PIDs of Firecracker processes whose command line
// or working directory ties them to runDir.
func vmmProcesses(runDir string) []string {
	var out []string
	entries, _ := os.ReadDir("/proc")
	for _, e := range entries {
		pid := e.Name()
		if pid[0] < '0' || pid[0] > '9' {
			continue
		}
		exe, err := os.Readlink("/proc/" + pid + "/exe")
		if err != nil || !strings.Contains(filepath.Base(exe), "firecracker") {
			continue
		}
		cwd, _ := os.Readlink("/proc/" + pid + "/cwd")
		root, _ := os.Readlink("/proc/" + pid + "/root")
		if strings.HasPrefix(cwd, runDir) || strings.HasPrefix(root, runDir) || strings.HasPrefix(exe, runDir) {
			out = append(out, fmt.Sprintf("%s (cwd %s)", pid, cwd))
		}
	}
	return out
}

func dirEntries(dir string) []string {
	var names []string
	_ = filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err == nil && p != dir {
			names = append(names, strings.TrimPrefix(p, dir+"/"))
		}
		return nil
	})
	return names
}

// assertNoLeaks is the cleanup contract: after Close there is no VMM process,
// no socket or log left in the run directory, and no snapshot file on disk.
func (e *env) assertNoLeaks(runDir, snapDir string) {
	e.t.Helper()
	// Process teardown is synchronous in Kill, but give /proc a moment.
	var procs []string
	for i := 0; i < 50; i++ {
		if procs = vmmProcesses(runDir); len(procs) == 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if len(procs) > 0 {
		e.t.Errorf("leaked VMM processes: %v", procs)
	}
	if left := dirEntries(runDir); len(left) > 0 {
		// The jailer layout keeps one empty parent directory.
		if !(len(left) == 1 && left[0] == "firecracker") {
			e.t.Errorf("leaked files in run dir: %v", left)
		}
	}
	if left := dirEntries(snapDir); len(left) > 0 {
		e.t.Errorf("leaked snapshot files: %v", left)
	}
}
