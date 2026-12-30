//go:build linux

package agent

import (
	"crypto/rand"
	_ "embed"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"

	"github.com/kokinedo/burrow/internal/proto"
)

//go:embed kernel.py
var kernelSource []byte

// session is a long-lived Python interpreter. Its heap is the state a fork
// preserves: every child restored from a snapshot wakes up with the same live
// interpreter, the same loaded data, and an agent that can keep talking to it.
type session struct {
	id   string
	cmd  *exec.Cmd
	ctl  *os.File // write end of the control pipe (fd 3 in the child)
	cg   *cgroup
	dead chan struct{}

	run sync.Mutex // one cell at a time

	mu   sync.Mutex
	sink *runSink // receives output while a cell is running
}

// runSink is the destination for one cell's output.
type runSink struct {
	c      *conn
	bud    *budget
	over   func()
	prefix []byte
	done   [2]chan int
}

func (s *Server) sessionStart(c *conn, req *proto.SessionRequest) {
	if req == nil || req.ID == "" {
		c.fail(errors.New("session_start: id required"))
		return
	}
	// Starting is idempotent: after a fork the child already has the
	// session, and the caller should not need to know that.
	s.mu.Lock()
	existing := s.sessions[req.ID]
	s.mu.Unlock()
	if existing != nil {
		_ = c.sendJSON(proto.FrameReply, map[string]int{"pid": existing.cmd.Process.Pid})
		return
	}
	script := "/run/burrow-kernel.py"
	if s.Unprivileged {
		script = os.TempDir() + "/burrow-kernel.py"
	}
	if err := os.WriteFile(script, kernelSource, 0o644); err != nil {
		c.fail(err)
		return
	}
	g, err := s.newCgroup(0)
	if err != nil {
		c.fail(err)
		return
	}
	ctlR, ctlW, err := os.Pipe()
	if err != nil {
		g.close()
		c.fail(err)
		return
	}
	outR, outW, _ := os.Pipe()
	errR, errW, _ := os.Pipe()
	cmd := exec.Command("python3", "-u", script)
	cmd.Env = userEnv(nil, false)
	if !s.Unprivileged {
		cmd.Dir = "/workspace"
	}
	cmd.Stdout, cmd.Stderr = outW, errW
	cmd.ExtraFiles = []*os.File{ctlR}
	cmd.SysProcAttr = s.sysProcAttr(g, false)
	if err := cmd.Start(); err != nil {
		for _, f := range []*os.File{ctlR, ctlW, outR, outW, errR, errW} {
			f.Close()
		}
		g.close()
		c.fail(fmt.Errorf("start python: %w", err))
		return
	}
	ctlR.Close()
	outW.Close()
	errW.Close()
	se := &session{id: req.ID, cmd: cmd, ctl: ctlW, cg: g, dead: make(chan struct{})}
	go se.pump(0, proto.FrameStdout, outR)
	go se.pump(1, proto.FrameStderr, errR)
	go func() {
		_ = cmd.Wait()
		close(se.dead)
		s.mu.Lock()
		if s.sessions[se.id] == se {
			delete(s.sessions, se.id)
		}
		s.mu.Unlock()
		ctlW.Close()
		g.close()
	}()
	s.mu.Lock()
	s.sessions[req.ID] = se
	s.mu.Unlock()
	_ = c.sendJSON(proto.FrameReply, map[string]int{"pid": cmd.Process.Pid})
}

// pump forwards one of the interpreter's output pipes for the life of the
// session, cutting it into cells at the end markers.
func (se *session) pump(idx int, t proto.FrameType, r *os.File) {
	defer r.Close()
	buf := make([]byte, 32<<10)
	sc := &markerScanner{}
	var cur *runSink
	for {
		n, err := r.Read(buf)
		if n > 0 {
			se.mu.Lock()
			sink := se.sink
			se.mu.Unlock()
			if sink != cur {
				// A new cell started: anything buffered belongs to no one.
				cur = sink
				sc.buf = sc.buf[:0]
				if sink != nil {
					sc.prefix = sink.prefix
				} else {
					sc.prefix = nil
				}
			}
			out, status, done := sc.feed(buf[:n])
			if sink != nil {
				if len(out) > 0 {
					allowed, exceeded := sink.bud.take(len(out))
					if allowed > 0 {
						_ = sink.c.send(t, out[:allowed])
					}
					if exceeded {
						sink.over()
					}
				}
				if done {
					sink.done[idx] <- status
				}
			}
		}
		if err != nil {
			return
		}
	}
}

func (se *session) interrupt() { _ = syscall.Kill(se.cmd.Process.Pid, syscall.SIGINT) }

func (se *session) kill() {
	if se.cg != nil {
		se.cg.kill()
	} else {
		_ = syscall.Kill(-se.cmd.Process.Pid, syscall.SIGKILL)
	}
}

func (s *Server) lookup(req *proto.SessionRequest) (*session, error) {
	if req == nil || req.ID == "" {
		return nil, errors.New("session id required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	se := s.sessions[req.ID]
	if se == nil {
		return nil, fmt.Errorf("no such session %q", req.ID)
	}
	return se, nil
}

func (s *Server) sessionRun(c *conn, req *proto.SessionRequest) {
	se, err := s.lookup(req)
	if err != nil {
		c.fail(err)
		return
	}
	se.run.Lock()
	defer se.run.Unlock()
	start := time.Now()

	var nonce [8]byte
	_, _ = rand.Read(nonce[:])
	hexNonce := hex.EncodeToString(nonce[:]) // 16 bytes
	maxOut := req.MaxOutput
	if maxOut <= 0 {
		maxOut = defaultMaxOutput
	}
	var overOnce sync.Once
	sink := &runSink{
		c:      c,
		bud:    newBudget(maxOut),
		prefix: []byte("\x00\x1eBURROW:" + hexNonce + ":"),
		done:   [2]chan int{make(chan int, 1), make(chan int, 1)},
	}
	sink.over = func() { overOnce.Do(se.interrupt) }
	se.mu.Lock()
	se.sink = sink
	se.mu.Unlock()
	defer func() {
		se.mu.Lock()
		se.sink = nil
		se.mu.Unlock()
	}()

	body := append([]byte(hexNonce), req.Code...)
	frame := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(frame, uint32(len(body)))
	copy(frame[4:], body)
	if _, err := se.ctl.Write(frame); err != nil {
		c.fail(fmt.Errorf("session is gone: %w", err))
		return
	}

	var timeout <-chan time.Time
	if req.TimeoutMs > 0 {
		tm := time.NewTimer(time.Duration(req.TimeoutMs) * time.Millisecond)
		defer tm.Stop()
		timeout = tm.C
	}
	cancelled := watchCancel(c)
	var st proto.ExitStatus
	var grace <-chan time.Time
	status, got := 0, 0
	doneOut, doneErr := sink.done[0], sink.done[1]
	for got < 2 {
		select {
		case v := <-doneOut:
			status, got = v, got+1
			doneOut = nil
		case <-doneErr:
			got++
			doneErr = nil
		case <-timeout:
			// First ask politely: KeyboardInterrupt keeps the session
			// (and its state) alive. If the cell ignores it, kill.
			st.TimedOut = true
			timeout = nil
			se.interrupt()
			grace = time.After(2 * time.Second)
		case <-cancelled:
			cancelled = nil
			se.interrupt()
			if grace == nil {
				grace = time.After(2 * time.Second)
			}
		case <-grace:
			se.kill()
			<-se.dead
		case <-se.dead:
			st.Code = 137
			st.Signal = "SIGKILL"
			st.OOMKilled = se.cg.oomKills() > 0
			st.Truncated = sink.bud.wasExceeded()
			st.DurationMs = ms(start)
			_ = c.sendJSON(proto.FrameExit, st)
			return
		}
	}
	st.Code = status
	st.Truncated = sink.bud.wasExceeded()
	st.DurationMs = ms(start)
	_ = c.sendJSON(proto.FrameExit, st)
}

func (s *Server) sessionStop(c *conn, req *proto.SessionRequest) {
	se, err := s.lookup(req)
	if err != nil {
		c.fail(err)
		return
	}
	se.kill()
	<-se.dead
	_ = c.sendJSON(proto.FrameReply, struct{}{})
}
