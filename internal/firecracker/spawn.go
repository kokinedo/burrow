//go:build linux

package firecracker

import (
	"os/exec"
	"runtime"
	"sync"
)

// PR_SET_PDEATHSIG is tied to the *thread* that forked the child, not the
// process: if that OS thread exits, the child gets the signal even though the
// control plane is alive. The Go runtime is free to retire threads, so every
// VMM is started from one goroutine that is locked to an OS thread and never
// returns.
var (
	spawnOnce sync.Once
	spawnCh   chan spawnReq
)

type spawnReq struct {
	cmd  *exec.Cmd
	done chan error
}

func spawn(cmd *exec.Cmd) error {
	spawnOnce.Do(func() {
		spawnCh = make(chan spawnReq)
		go func() {
			runtime.LockOSThread()
			for r := range spawnCh {
				r.done <- r.cmd.Start()
			}
		}()
	})
	r := spawnReq{cmd: cmd, done: make(chan error, 1)}
	spawnCh <- r
	return <-r.done
}
