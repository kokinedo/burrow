//go:build linux

package agent

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/kokinedo/burrow/internal/proto"
)

// cgroup is a per-run cgroup v2 directory. It gives the agent two things a
// process group cannot: a task limit that stops fork bombs, and cgroup.kill,
// which kills every descendant even if it called setsid or double-forked.
type cgroup struct {
	dir string
	fd  int
}

func (s *Server) newCgroup(pidsMax int) (*cgroup, error) {
	if s.CgroupRoot == "" {
		return nil, nil
	}
	s.mu.Lock()
	s.seq++
	dir := fmt.Sprintf("%s/run-%d", s.CgroupRoot, s.seq)
	s.mu.Unlock()
	if err := os.Mkdir(dir, 0o755); err != nil {
		return nil, err
	}
	if pidsMax <= 0 {
		pidsMax = defaultPidsMax
	}
	if err := os.WriteFile(dir+"/pids.max", []byte(strconv.Itoa(pidsMax)), 0o644); err != nil {
		os.Remove(dir)
		return nil, fmt.Errorf("pids.max: %w", err)
	}
	fd, err := unix.Open(dir, unix.O_DIRECTORY|unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		os.Remove(dir)
		return nil, err
	}
	return &cgroup{dir: dir, fd: fd}, nil
}

func (g *cgroup) kill() {
	if g == nil {
		return
	}
	_ = os.WriteFile(g.dir+"/cgroup.kill", []byte("1"), 0o644)
}

func (g *cgroup) oomKills() int {
	if g == nil {
		return 0
	}
	b, err := os.ReadFile(g.dir + "/memory.events")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if v, ok := strings.CutPrefix(line, "oom_kill "); ok {
			n, _ := strconv.Atoi(strings.TrimSpace(v))
			return n
		}
	}
	return 0
}

// close kills anything left and removes the cgroup. rmdir fails with EBUSY
// until the killed tasks have been reaped, so it retries briefly.
func (g *cgroup) close() {
	if g == nil {
		return
	}
	g.kill()
	unix.Close(g.fd)
	for i := 0; i < 200; i++ {
		if err := os.Remove(g.dir); err == nil || os.IsNotExist(err) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	logf("cgroup %s not removed", g.dir)
}

func (s *Server) sysProcAttr(g *cgroup, root bool) *syscall.SysProcAttr {
	attr := &syscall.SysProcAttr{Setsid: true}
	if g != nil {
		attr.UseCgroupFD = true
		attr.CgroupFD = g.fd
	}
	if !root && !s.Unprivileged {
		attr.Credential = &syscall.Credential{Uid: sandboxUID, Gid: sandboxGID, Groups: []uint32{sandboxGID}}
	}
	return attr
}

func userEnv(extra []string, root bool) []string {
	env := baseEnv()
	if !root {
		for i, kv := range env {
			if strings.HasPrefix(kv, "HOME=") {
				env[i] = "HOME=/home/sandbox"
			}
		}
		env = append(env, "USER=sandbox")
	}
	return append(env, extra...)
}

// pump copies r to the host as frames of type t until EOF, charging every byte
// against the shared budget. When the budget runs out it calls over() once and
// keeps draining (and discarding) so the writer never blocks on a full pipe.
func pump(c *conn, t proto.FrameType, r io.Reader, b *budget, over func()) {
	buf := make([]byte, 32<<10)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			allowed, exceeded := b.take(n)
			if allowed > 0 {
				_ = c.send(t, buf[:allowed])
			}
			if exceeded {
				over()
			}
		}
		if err != nil {
			return
		}
	}
}

func (s *Server) exec(c *conn, req *proto.ExecRequest) {
	start := time.Now()
	g, err := s.newCgroup(req.PidsMax)
	if err != nil {
		c.fail(fmt.Errorf("cgroup: %w", err))
		return
	}
	defer g.close()

	cmd := exec.Command(req.Argv[0], req.Argv[1:]...)
	cmd.Env = userEnv(req.Env, req.Root)
	cmd.Dir = req.Cwd
	if cmd.Dir == "" && !s.Unprivileged {
		cmd.Dir = "/workspace"
	}
	cmd.SysProcAttr = s.sysProcAttr(g, req.Root)

	// Pass real pipe fds rather than io.Writers: cmd.Wait then returns as
	// soon as the main process exits, even if a background grandchild still
	// holds the pipe. The cgroup kill below is what closes the write ends.
	outR, outW, err := os.Pipe()
	if err != nil {
		c.fail(err)
		return
	}
	errR, errW, err := os.Pipe()
	if err != nil {
		outR.Close()
		outW.Close()
		c.fail(err)
		return
	}
	cmd.Stdout, cmd.Stderr = outW, errW
	if len(req.Stdin) > 0 {
		inR, inW, perr := os.Pipe()
		if perr == nil {
			cmd.Stdin = inR
			go func() {
				_, _ = inW.Write(req.Stdin)
				inW.Close()
			}()
			defer inR.Close()
		}
	}
	if err := cmd.Start(); err != nil {
		outR.Close()
		outW.Close()
		errR.Close()
		errW.Close()
		// Not being able to start the program is a result, not a transport
		// failure: report it the way a shell would.
		_ = c.send(proto.FrameStderr, []byte(err.Error()+"\n"))
		_ = c.sendJSON(proto.FrameExit, proto.ExitStatus{Code: 127, DurationMs: ms(start)})
		return
	}
	outW.Close()
	errW.Close()

	killAll := func() {
		if g != nil {
			g.kill()
		} else {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
	}

	maxOut := req.MaxOutput
	if maxOut <= 0 {
		maxOut = defaultMaxOutput
	}
	bud := newBudget(maxOut)
	var overOnce sync.Once
	over := func() { overOnce.Do(killAll) }

	var pumps sync.WaitGroup
	pumps.Add(2)
	go func() { defer pumps.Done(); pump(c, proto.FrameStdout, outR, bud, over) }()
	go func() { defer pumps.Done(); pump(c, proto.FrameStderr, errR, bud, over) }()

	waited := make(chan error, 1)
	go func() { waited <- cmd.Wait() }()

	var timeout <-chan time.Time
	if req.TimeoutMs > 0 {
		tm := time.NewTimer(time.Duration(req.TimeoutMs) * time.Millisecond)
		defer tm.Stop()
		timeout = tm.C
	}
	cancelled := watchCancel(c)

	var st proto.ExitStatus
	var werr error
	select {
	case werr = <-waited:
	case <-timeout:
		st.TimedOut = true
		killAll()
		werr = <-waited
	case <-cancelled:
		killAll()
		<-waited
		pumps.Wait()
		outR.Close()
		errR.Close()
		return
	}
	// The main process is gone. Anything it left running dies now, which
	// also closes the last write ends so the pumps see EOF.
	killAll()
	pumps.Wait()
	outR.Close()
	errR.Close()

	st.Truncated = bud.wasExceeded()
	st.OOMKilled = g.oomKills() > 0
	st.DurationMs = ms(start)
	var ee *exec.ExitError
	switch {
	case werr == nil:
		st.Code = 0
	case errors.As(werr, &ee):
		ws := ee.Sys().(syscall.WaitStatus)
		if ws.Signaled() {
			st.Signal = unix.SignalName(ws.Signal())
			st.Code = 128 + int(ws.Signal())
		} else {
			st.Code = ws.ExitStatus()
		}
	default:
		st.Code = 126
	}
	_ = c.sendJSON(proto.FrameExit, st)
}

func ms(since time.Time) float64 { return float64(time.Since(since).Microseconds()) / 1000 }
